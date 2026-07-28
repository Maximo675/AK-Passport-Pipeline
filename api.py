"""
AK Passport Pipeline — API HTTP (FastAPI)

Expõe o pipeline para ser acionado pelo n8n (ou qualquer outro sistema externo).

Iniciar:
    uvicorn api:app --host 0.0.0.0 --port 8000

Endpoints:
    POST /pipeline/run          — dispara o pipeline em background
    GET  /pipeline/status       — retorna o status da última execução
    GET  /pipeline/relatorio    — retorna o relatorio_consolidado.json mais recente
    GET  /health                — verificação de saúde
"""
from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from threading import Thread
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

import sqlite3

from pipeline.config import DOWNLOADS_DIR, PROJECT_DIR, REPORTS_DIR

# ── Regex para extrair metadados dos ZIPs de captura ─────────────────────────
# Formato: {COUNTRY}_{TIPO}_{SUBTIPO}_Err_{CODIGO}_{TIMESTAMP}.zip
# Ex:      BRN_Wh_1_Err_11_20240326153045.zip
_RE_ZIP_FULL = re.compile(
    r"^([A-Z]{3})_([A-Z0-9]+)_(\d+)_Err_(\d+)_(\d+)",
    re.IGNORECASE,
)

# Tipos de captura que compõem um pacote completo de treino
_TIPOS_CAPTURA = frozenset({"Wh", "Uv", "Ir"})

app = FastAPI(
    title="AK Passport Pipeline API",
    description="Aciona e monitora o pipeline de passaportes via HTTP.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://localhost:3000", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_DB_PATH = PROJECT_DIR / "passports.db"


def _db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

# ─── Estado da última execução ────────────────────────────────────────────────

_estado: Dict[str, Any] = {
    "status":      "idle",        # idle | running | completed | error
    "iniciado_em": None,
    "concluido_em": None,
    "duracao_s":   None,
    "codigo_saida": None,
    "ultimo_log":  None,
}


def _executar_pipeline() -> None:
    """Roda o pipeline em uma thread separada e atualiza _estado."""
    global _estado
    inicio = datetime.now(timezone.utc)
    _estado.update(
        status="running",
        iniciado_em=inicio.isoformat(),
        concluido_em=None,
        duracao_s=None,
        codigo_saida=None,
        ultimo_log=None,
    )

    try:
        resultado = subprocess.run(
            [sys.executable, "-m", "pipeline.flows.full_pipeline"],
            cwd=str(PROJECT_DIR),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        fim = datetime.now(timezone.utc)
        duracao = (fim - inicio).total_seconds()
        saida = resultado.stdout or resultado.stderr or ""
        _estado.update(
            status="completed" if resultado.returncode == 0 else "error",
            concluido_em=fim.isoformat(),
            duracao_s=round(duracao, 1),
            codigo_saida=resultado.returncode,
            ultimo_log=saida[-3000:],  # últimas 3000 chars do log
        )
    except Exception as exc:
        fim = datetime.now(timezone.utc)
        _estado.update(
            status="error",
            concluido_em=fim.isoformat(),
            duracao_s=round((fim - inicio).total_seconds(), 1),
            codigo_saida=-1,
            ultimo_log=str(exc),
        )


# ─── Endpoints ────────────────────────────────────────────────────────────────

@app.get("/health")
def health() -> Dict[str, str]:
    return {"status": "ok", "pipeline_status": _estado["status"]}


@app.post("/pipeline/run")
def pipeline_run() -> JSONResponse:
    """
    Dispara o pipeline em background.
    Retorna 409 se já houver uma execução em andamento.
    """
    if _estado["status"] == "running":
        raise HTTPException(
            status_code=409,
            detail="Pipeline já está em execução. Aguarde a conclusão.",
        )

    thread = Thread(target=_executar_pipeline, daemon=True)
    thread.start()

    return JSONResponse(
        status_code=202,
        content={
            "mensagem":   "Pipeline iniciado.",
            "iniciado_em": datetime.now(timezone.utc).isoformat(),
            "status_url": "/pipeline/status",
        },
    )


@app.get("/pipeline/status")
def pipeline_status() -> Dict[str, Any]:
    """Retorna o estado atual/último da execução do pipeline."""
    return dict(_estado)


@app.get("/pipeline/relatorio")
def pipeline_relatorio() -> Any:
    """
    Retorna o conteúdo do relatorio_consolidado.json mais recente.
    Útil para o n8n ler os resultados sem precisar acessar o sistema de arquivos.
    """
    caminho = REPORTS_DIR / "relatorio_consolidado.json"
    if not caminho.is_file():
        raise HTTPException(
            status_code=404,
            detail="Relatório não encontrado. Execute o pipeline primeiro.",
        )
    try:
        dados = json.loads(caminho.read_text(encoding="utf-8"))
        return dados
    except (json.JSONDecodeError, OSError) as exc:
        raise HTTPException(status_code=500, detail=f"Erro ao ler relatório: {exc}")


@app.get("/pipeline/relatorio/resumo")
def pipeline_relatorio_resumo() -> Dict[str, Any]:
    """
    Retorna apenas o resumo de contagens por status.
    Ideal para o n8n decidir se deve enviar notificação.
    """
    caminho = REPORTS_DIR / "relatorio_consolidado.json"
    if not caminho.is_file():
        raise HTTPException(status_code=404, detail="Relatório não encontrado.")

    dados = json.loads(caminho.read_text(encoding="utf-8"))

    contagens: Dict[str, int] = {
        "CONFIRMADO": 0,
        "MODELO_NOVO": 0,
        "AGUARDA_INVESTIGACAO": 0,
        "SEM_DATA": 0,
    }
    for item in dados:
        status = item.get("STATUS", "")
        if status in contagens:
            contagens[status] += 1

    return {
        "gerado_em":       dados[0].get("gerado_em") if dados else None,
        "total_modelos":   len(dados),
        "contagens":       contagens,
        "requer_atencao":  contagens["MODELO_NOVO"] + contagens["AGUARDA_INVESTIGACAO"],
    }


# ─── Seleção de melhores ZIPs ─────────────────────────────────────────────────

def _selecionar_melhores_zips(
    modelos_novos: List[Dict[str, Any]],
    downloads_dir: Path,
) -> List[Dict[str, Any]]:
    """Para cada MODELO_NOVO, seleciona os melhores ZIPs do diretório de downloads.

    Critérios (em ordem de prioridade):
    1. Código de erro 11 (modelo não reconhecido = captura tecnicamente limpa)
    2. Menor código de erro entre os disponíveis
    3. Timestamp mais recente dentro do melhor código de erro
    4. Sessão completa (Wh + Uv + Ir presentes) preferida sobre incompleta
    """
    # Indexa ZIPs disponíveis: (country, subtipo) → lista de candidatos
    zips_index: Dict[Tuple[str, str], List[Dict]] = {}

    for zip_path in downloads_dir.rglob("*.zip"):
        m = _RE_ZIP_FULL.match(zip_path.stem)
        if not m:
            continue
        country, tipo, subtipo, erro, timestamp = m.groups()
        chave: Tuple[str, str] = (country.upper(), subtipo)
        zips_index.setdefault(chave, []).append(
            {
                "path":      zip_path,
                "tipo":      tipo.upper(),
                "erro":      int(erro),
                "timestamp": timestamp,
            }
        )

    resultado: List[Dict[str, Any]] = []

    for modelo in modelos_novos:
        country = modelo.get("CÓD", "")
        subtipo = modelo.get("SUBTIPO", "")
        chave   = (country.upper(), subtipo)

        candidatos = zips_index.get(chave, [])
        if not candidatos:
            resultado.append({**modelo, "zips": [], "sessao_completa": False,
                               "tipos_disponiveis": []})
            continue

        # Agrupa por (erro, timestamp) → "sessões"
        sessoes: Dict[Tuple[int, str], List[Dict]] = {}
        for c in candidatos:
            sk = (c["erro"], c["timestamp"])
            sessoes.setdefault(sk, []).append(c)

        # Ordena: menor erro primeiro; dentro do mesmo erro, timestamp mais recente
        sessoes_ordenadas = sorted(
            sessoes.items(),
            key=lambda x: (x[0][0], -(int(x[0][1]))),
        )

        # Prefere sessão completa (todos os 3 tipos)
        melhor: Optional[List[Dict]] = None
        for (_, _ts), zips in sessoes_ordenadas:
            tipos = {z["tipo"] for z in zips}
            if _TIPOS_CAPTURA.issubset(tipos):
                melhor = zips
                break

        # Fallback: melhor sessão disponível, mesmo que incompleta
        if melhor is None:
            melhor = sessoes_ordenadas[0][1]

        tipos_presentes = {z["tipo"] for z in melhor}

        resultado.append(
            {
                **modelo,
                "zips": [str(z["path"]) for z in melhor],
                "zips_erro":       melhor[0]["erro"] if melhor else None,
                "zips_timestamp":  melhor[0]["timestamp"] if melhor else None,
                "sessao_completa": _TIPOS_CAPTURA.issubset(tipos_presentes),
                "tipos_disponiveis": sorted(tipos_presentes),
            }
        )

    return resultado


# ─── Endpoints — Modelos Novos / Pacotes de Treino ────────────────────────────

@app.get(
    "/pipeline/modelos_novos/pacotes",
    summary="Lista MODELO_NOVO com os melhores ZIPs de captura selecionados",
)
def modelos_novos_pacotes() -> List[Dict[str, Any]]:
    """
    Para cada modelo classificado como MODELO_NOVO no último relatório, retorna
    os melhores ZIPs disponíveis para uso como pacote de treino pelos desenvolvedores.

    A seleção prefere:
    - Erro 11 (modelo não reconhecido, captura limpa)
    - Timestamp mais recente
    - Sessão completa com Wh + Uv + Ir
    """
    caminho = REPORTS_DIR / "relatorio_consolidado.json"
    if not caminho.is_file():
        raise HTTPException(
            status_code=404,
            detail="Relatório não encontrado. Execute o pipeline primeiro.",
        )

    dados         = json.loads(caminho.read_text(encoding="utf-8"))
    modelos_novos = [d for d in dados if d.get("STATUS") == "MODELO_NOVO"]

    if not modelos_novos:
        return []

    return _selecionar_melhores_zips(modelos_novos, DOWNLOADS_DIR)


@app.get(
    "/pipeline/modelos_novos/{country}/{subtipo}/download",
    summary="Baixa pacote ZIP com as melhores capturas do modelo para treino",
)
def download_pacote_treino(country: str, subtipo: str) -> StreamingResponse:
    """
    Retorna um único arquivo ZIP contendo os melhores arquivos de captura
    (Wh, Uv e Ir) do modelo informado, prontos para serem usados no treino.

    Parâmetros:
    - country: código ISO 3166-1 alpha-3 em maiúsculas (ex: BRN)
    - subtipo: número do subtipo do documento (ex: 1)
    """
    caminho = REPORTS_DIR / "relatorio_consolidado.json"
    if not caminho.is_file():
        raise HTTPException(status_code=404, detail="Relatório não encontrado.")

    dados         = json.loads(caminho.read_text(encoding="utf-8"))
    modelos_novos = [d for d in dados if d.get("STATUS") == "MODELO_NOVO"]
    pacotes       = _selecionar_melhores_zips(modelos_novos, DOWNLOADS_DIR)

    pacote = next(
        (
            p for p in pacotes
            if p.get("CÓD", "").upper() == country.upper()
            and p.get("SUBTIPO", "") == subtipo
        ),
        None,
    )

    if pacote is None:
        raise HTTPException(
            status_code=404,
            detail=f"Modelo {country}/{subtipo} não encontrado no relatório.",
        )

    arquivos = [Path(z) for z in pacote.get("zips", []) if Path(z).exists()]
    if not arquivos:
        raise HTTPException(
            status_code=404,
            detail=f"Nenhum arquivo ZIP de captura encontrado para {country}/{subtipo}.",
        )

    # Empacota todos os ZIPs da sessão em um único arquivo para download
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        for arq in arquivos:
            zf.write(arq, arq.name)

    buffer.seek(0)
    nome_arquivo = f"{country.upper()}_{subtipo}_pacote_treino.zip"

    return StreamingResponse(
        buffer,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{nome_arquivo}"'},
    )


# ─── Dashboard endpoints ──────────────────────────────────────────────────────

@app.get("/dashboard/stats")
def dashboard_stats() -> Dict[str, Any]:
    """Estatísticas gerais para o dashboard React."""
    if not _DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Banco de dados não encontrado.")
    conn = _db_connect()
    try:
        total    = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID").fetchone()[0]
        paises   = conn.execute("SELECT COUNT(DISTINCT country) FROM DOCUMENT_ID").fetchone()[0]
        sem_data = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE model='ND'").fetchone()[0]
        inuteis  = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE status='unusable'").fetchone()[0]
        por_status = {
            row[0]: row[1]
            for row in conn.execute("SELECT status, COUNT(*) FROM DOCUMENT_ID GROUP BY status")
        }
    finally:
        conn.close()

    docs_novos: List[Dict] = []
    p = REPORTS_DIR / "documentos_novos.json"
    if p.exists():
        try:
            docs_novos = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            pass

    top_paises_rows = []
    conn2 = _db_connect()
    try:
        top_paises_rows = conn2.execute(
            "SELECT country, COUNT(*) as total FROM DOCUMENT_ID GROUP BY country ORDER BY total DESC LIMIT 20"
        ).fetchall()
    finally:
        conn2.close()

    return {
        "total":       total,
        "paises":      paises,
        "sem_data":    sem_data,
        "inuteis":     inuteis,
        "por_status":  por_status,
        "docs_novos":  len(docs_novos),
        "top_paises":  [{"country": r[0], "total": r[1]} for r in top_paises_rows],
    }


@app.get("/dashboard/documents")
def dashboard_documents(
    country: Optional[str] = Query(None),
    status:  Optional[str] = Query(None),
    year:    Optional[str] = Query(None),
    page:    int           = Query(1, ge=1),
    limit:   int           = Query(50, ge=1, le=500),
) -> Dict[str, Any]:
    """Lista documentos com filtros e paginação."""
    if not _DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Banco de dados não encontrado.")
    conn = _db_connect()
    try:
        where_clauses: List[str] = []
        params: List[Any] = []
        if country:
            where_clauses.append("country = ?")
            params.append(country.upper())
        if status:
            where_clauses.append("status = ?")
            params.append(status)
        if year:
            where_clauses.append("model = ?")
            params.append(year)

        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
        total = conn.execute(
            f"SELECT COUNT(*) FROM DOCUMENT_ID {where_sql}", params
        ).fetchone()[0]

        offset = (page - 1) * limit
        rows = conn.execute(
            f"SELECT id, country, type, subtype, model AS year, status "
            f"FROM DOCUMENT_ID {where_sql} ORDER BY country, subtype "
            f"LIMIT ? OFFSET ?",
            params + [limit, offset],
        ).fetchall()

        countries = [r[0] for r in conn.execute(
            "SELECT DISTINCT country FROM DOCUMENT_ID ORDER BY country"
        ).fetchall()]
        years = [r[0] for r in conn.execute(
            "SELECT DISTINCT model FROM DOCUMENT_ID WHERE model != 'ND' ORDER BY model"
        ).fetchall()]
    finally:
        conn.close()

    return {
        "total":     total,
        "page":      page,
        "limit":     limit,
        "pages":     (total + limit - 1) // limit,
        "items":     [dict(r) for r in rows],
        "countries": countries,
        "years":     years,
    }


@app.put("/dashboard/documents/{doc_id}/status")
def update_document_status(doc_id: int, body: Dict[str, str]) -> Dict[str, Any]:
    """Atualiza o status de um documento."""
    novo_status = body.get("status", "")
    if novo_status not in {"active", "unusable", "review"}:
        raise HTTPException(status_code=422, detail="Status inválido.")
    if not _DB_PATH.exists():
        raise HTTPException(status_code=404, detail="Banco de dados não encontrado.")
    conn = sqlite3.connect(_DB_PATH)
    try:
        cur = conn.execute("UPDATE DOCUMENT_ID SET status=? WHERE id=?", [novo_status, doc_id])
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail=f"Documento {doc_id} não encontrado.")
    finally:
        conn.close()
    return {"id": doc_id, "status": novo_status}


@app.get("/dashboard/gallery")
def gallery_countries() -> List[str]:
    """Lista países com imagens UV disponíveis."""
    if not DOWNLOADS_DIR.exists():
        return []
    return sorted([
        p.name for p in DOWNLOADS_DIR.iterdir()
        if p.is_dir() and not p.name.startswith("_")
        and any(p.rglob("_uv_preview/*.bmp"))
    ])


@app.get("/dashboard/gallery/{country}")
def gallery_images(country: str) -> List[str]:
    """Lista nomes de imagens UV de um país."""
    pasta = DOWNLOADS_DIR / country.upper()
    if not pasta.exists():
        raise HTTPException(status_code=404, detail=f"País {country} não encontrado.")
    imgs = []
    for preview in pasta.rglob("_uv_preview"):
        if preview.is_dir():
            imgs.extend(img.name for img in sorted(preview.glob("*.bmp")))
    if not imgs:
        raise HTTPException(status_code=404, detail="Nenhuma imagem UV encontrada.")
    return imgs


@app.get("/dashboard/gallery/{country}/{filename}")
def serve_gallery_image(country: str, filename: str) -> FileResponse:
    """Serve uma imagem UV como arquivo."""
    pasta = DOWNLOADS_DIR / country.upper()
    if not pasta.exists():
        raise HTTPException(status_code=404, detail="País não encontrado.")
    for preview in pasta.rglob("_uv_preview"):
        candidate = preview / filename
        if candidate.exists() and candidate.suffix.lower() == ".bmp":
            return FileResponse(str(candidate), media_type="image/bmp")
    raise HTTPException(status_code=404, detail="Imagem não encontrada.")


@app.get("/dashboard/reports/errors")
def reports_errors(country: Optional[str] = Query(None)) -> List[Dict[str, Any]]:
    """Dados de erros ICAO/NO_ICAO para o relatório."""
    p = REPORTS_DIR / "contagem_erros_icao_no_icao.json"
    if not p.exists():
        raise HTTPException(status_code=404, detail="Relatório de erros não encontrado.")
    relatorio: Dict = json.loads(p.read_text(encoding="utf-8"))
    linhas = []
    for pais, tipos in relatorio.items():
        if country and pais.upper() != country.upper():
            continue
        for tipo, erros_dict in tipos.items():
            for codigo, count in erros_dict.items():
                linhas.append({"country": pais, "type": tipo, "code": codigo, "count": count})
    return sorted(linhas, key=lambda x: (-x["count"], x["country"]))
