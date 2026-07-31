"""
API REST do AK Passport Pipeline — expõe endpoints para o N8N via ngrok.

Executar:
    uvicorn pipeline.api.server:app --host 0.0.0.0 --port 8000 --reload
"""
from __future__ import annotations

import base64
import io

from dotenv import load_dotenv

load_dotenv()  # carrega .env automaticamente ao iniciar o servidor
import hmac
import json
import os
import re
import sqlite3
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from PIL import Image, UnidentifiedImageError
from pydantic import BaseModel

from pipeline.config import DB_PATH, DOWNLOADS_DIR, REPORTS_DIR
from pipeline.flows.full_pipeline import ak_passport_pipeline as _run_flow

# ─── CONFIGURAÇÃO ─────────────────────────────────────────────────────────────

GENERATOR_DB = Path(
    os.environ.get(
        "AKP_GENERATOR_DB",
        str(
            Path(os.environ.get("USERPROFILE", Path.home()))
            / "Desktop"
            / "Desevolvimento"
            / "dpf-database-generator-master"
            / "dpf-database-generator"
            / "databases"
            / "passports.db"
        ),
    )
)

app = FastAPI(
    title="AK Passport Pipeline API",
    version="2.0.0",
    description="API para integração com N8N: pipeline OCI, análise IA e relatórios.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── AUTENTICAÇÃO (API KEY) ───────────────────────────────────────────────────
# Chave única compartilhada (n8n + colegas), enviada no header `X-API-Key`.
# Configurar via variável de ambiente AKP_API_KEY (.env / docker-compose.yml).
# Se não configurada, o servidor fica aberto (conveniência p/ dev local) — mas
# um aviso é impresso no startup para não passar despercebido em produção.
API_KEY = os.environ.get("AKP_API_KEY", "")

# Endpoints que não exigem chave: health check (usado pelo HEALTHCHECK do
# Dockerfile) e a documentação interativa do FastAPI.
_ROTAS_PUBLICAS = {"/", "/docs", "/openapi.json", "/redoc"}

if not API_KEY:
    print(
        "[AVISO] AKP_API_KEY não configurada — a API está SEM autenticação. "
        "Defina AKP_API_KEY no .env antes de expor este serviço para outras pessoas."
    )


@app.middleware("http")
async def verificar_api_key(request: Request, call_next):
    """Exige o header `X-API-Key` (== AKP_API_KEY) em todas as rotas, exceto as
    públicas (health check / docs) e requisições de preflight CORS (OPTIONS).
    """
    if not API_KEY or request.method == "OPTIONS" or request.url.path in _ROTAS_PUBLICAS:
        return await call_next(request)

    chave_recebida = request.headers.get("X-API-Key", "")
    if not hmac.compare_digest(chave_recebida, API_KEY):
        return JSONResponse(
            status_code=401,
            content={"detail": "API key ausente ou inválida (header X-API-Key)."},
        )
    return await call_next(request)


# ─── ESTADO DA EXECUÇÃO ───────────────────────────────────────────────────────

_estado: dict = {"status": "idle", "run_id": None, "error": None, "sumario": None}
_lock = threading.Lock()


class RunRequest(BaseModel):
    """Parâmetros opcionais para disparo do pipeline via API."""

    paises: Optional[List[str]] = None
    erros: Optional[List[str]] = None
    deletar_invalidos: bool = True
    gerar_banco: bool = True
    full_scan: bool = False


def _run_pipeline_bg(req: RunRequest) -> None:
    try:
        resultado = _run_flow(
            paises=req.paises,
            erros=req.erros,
            deletar_invalidos=req.deletar_invalidos,
            gerar_banco=req.gerar_banco,
            full_scan=req.full_scan,
        )
        with _lock:
            _estado["status"] = "done"
            _estado["sumario"] = resultado
    except Exception as exc:  # pylint: disable=broad-exception-caught
        with _lock:
            _estado["status"] = "error"
            _estado["error"] = str(exc)


# ─── ENDPOINTS PIPELINE ───────────────────────────────────────────────────────

@app.get("/")
def root() -> dict:
    """Health check — retorna status do serviço e caminho do banco do generator."""
    return {
        "service": "AK Passport Pipeline API",
        "status": "online",
        "generator_db": str(GENERATOR_DB),
    }


@app.post("/pipeline/run")
def run_pipeline(req: RunRequest = RunRequest()) -> dict:
    """Inicia o pipeline em background. Retorna imediatamente com run_id."""
    with _lock:
        if _estado["status"] == "running":
            return {"status": "already_running", "run_id": _estado["run_id"]}
        run_id = str(uuid.uuid4())[:8]
        _estado.update({"status": "running", "run_id": run_id, "error": None, "sumario": None})

    threading.Thread(target=_run_pipeline_bg, args=(req,), daemon=True).start()
    return {"status": "started", "run_id": run_id}


@app.get("/pipeline/status")
def get_status() -> dict:
    """Retorna o estado atual da execução do pipeline (idle/running/done/error)."""
    with _lock:
        return dict(_estado)


@app.get("/pipeline/relatorio/resumo")
def get_resumo() -> dict:
    """Agrega contagens do banco SQLite e os relatórios de erro gerados pelo pipeline."""
    sumario_path = REPORTS_DIR / "sumario_ultima_execucao.json"
    relatorio_path = REPORTS_DIR / "contagem_erros_icao_no_icao.json"

    sumario: dict = {}
    if sumario_path.exists():
        sumario = json.loads(sumario_path.read_text("utf-8"))

    relatorio: dict = {}
    if relatorio_path.exists():
        relatorio = json.loads(relatorio_path.read_text("utf-8"))

    contagens = {"CONFIRMADO": 0, "MODELO_NOVO": 0, "AGUARDA_INVESTIGACAO": 0, "SEM_DATA": 0}
    if DB_PATH.exists():
        conn = sqlite3.connect(DB_PATH)
        try:
            for (status,) in conn.execute("SELECT status FROM DOCUMENT_ID").fetchall():
                if status in contagens:
                    contagens[status] += 1
                elif status == "unusable":
                    contagens["SEM_DATA"] += 1
        finally:
            conn.close()

    return {
        "pipeline_status": _estado["status"],
        "contagens": contagens,
        "requer_atencao": contagens["MODELO_NOVO"] + contagens["AGUARDA_INVESTIGACAO"],
        "total_modelos": sum(contagens.values()),
        "relatorio_erros": relatorio,
        "sumario": sumario,
    }


# ─── ENDPOINTS MODELOS NOVOS ──────────────────────────────────────────────────

@app.get("/pipeline/modelos_novos/pacotes")
def get_modelos_novos() -> list:
    """
    Cruza o relatório de erros do OCI com o banco de treinamento do generator.
    Retorna modelos onde o país não foi treinado ou tem erros recorrentes.
    """
    if not GENERATOR_DB.exists():
        raise HTTPException(404, f"Banco do generator não encontrado: {GENERATOR_DB}")

    relatorio_path = REPORTS_DIR / "contagem_erros_icao_no_icao.json"
    if not relatorio_path.exists():
        raise HTTPException(404, "Relatório não encontrado. Execute o pipeline primeiro.")

    relatorio: dict = json.loads(relatorio_path.read_text("utf-8"))

    gen_conn = sqlite3.connect(GENERATOR_DB)
    try:
        paises_treinados = {
            r[0]
            for r in gen_conn.execute("SELECT DISTINCT country FROM DOCUMENT_ID").fetchall()
        }
    finally:
        gen_conn.close()

    pacotes = []
    for pais, tipos in relatorio.items():
        treinado = pais in paises_treinados
        for tipo_icao, erros_dict in tipos.items():
            total = sum(erros_dict.values())
            codigos = list(erros_dict.keys())
            pacotes.append({
                "PAÍS": pais,
                "CÓD": pais,
                "TIPO": tipo_icao,
                "SUBTIPO": "1",
                "ERROS": ", ".join(codigos),
                "OCORRÊNCIAS": total,
                "tipos_disponiveis": [tipo_icao],
                "sessao_completa": False,
                "pais_treinado": treinado,
                "motivo": "erro_recorrente" if treinado else "pais_nao_treinado",
            })

    return pacotes


@app.get("/pipeline/db/country/{cod}")
def get_country_models(cod: str) -> dict:
    """Retorna modelos e LAYERS conhecidos para um país no banco do generator."""
    if not GENERATOR_DB.exists():
        raise HTTPException(404, "Banco do generator não encontrado.")

    conn = sqlite3.connect(GENERATOR_DB)
    try:
        rows = conn.execute(
            """
            SELECT d.id, d.country, d.type, d.subtype, d.model, e.metrics, e.version
            FROM DOCUMENT_ID d
            LEFT JOIN EMBEDDINGS e ON e.doc_id = d.id
            WHERE d.country = ?
            ORDER BY d.subtype, d.model
            """,
            (cod.upper(),),
        ).fetchall()
    finally:
        conn.close()

    if not rows:
        return {"country": cod.upper(), "trained": False, "models": []}

    models = []
    for row in rows:
        layers: List[str] = []
        if row[5]:
            try:
                m = json.loads(row[5])
                layers = [lyr for lyr in m.get("LAYERS", []) if lyr != "VOID"]
            except (json.JSONDecodeError, ValueError, TypeError):
                pass
        models.append({
            "id": row[0],
            "country": row[1],
            "type": row[2],
            "subtype": row[3],
            "year": row[4],
            "layers": layers,
            "version": row[6],
        })

    return {"country": cod.upper(), "trained": True, "models": models}


@app.get("/pipeline/modelos_novos/{cod}/{subtipo}/imagem_uv")
def get_uv_image(cod: str, subtipo: str) -> dict:
    """
    Retorna a melhor imagem UV disponível como JPEG base64 (compatível com GPT-4o Vision).

    Primeiro tenta o ZIP específico identificado para este (cod, subtipo) em
    documentos_novos.json (gerado por `identificar_documentos_novos_vs_db` via
    comparação visual/hash perceptual) — necessário porque um país pode ter
    vários candidatos a modelo novo ao mesmo tempo, cada um com sua própria
    imagem. Sem isso, o endpoint sempre devolvia "o primeiro .bmp encontrado"
    na pasta do país, ignorando qual subtipo foi pedido.
    """
    pasta = DOWNLOADS_DIR / cod.upper()
    if not pasta.exists():
        raise HTTPException(404, f"Pasta de downloads para {cod} não encontrada.")

    # Tenta o ZIP específico deste candidato, via documentos_novos.json
    docs_novos_path = REPORTS_DIR / "documentos_novos.json"
    if docs_novos_path.exists():
        try:
            docs_novos: list = json.loads(docs_novos_path.read_text("utf-8"))
        except (json.JSONDecodeError, OSError):
            docs_novos = []
        for doc in docs_novos:
            mesmo_pais = str(doc.get("country", "")).upper() == cod.upper()
            mesmo_subtipo = str(doc.get("subtype", "")) == str(subtipo)
            if mesmo_pais and mesmo_subtipo:
                zip_path = Path(doc.get("zip_path", ""))
                if zip_path.is_file():
                    dados = _extrair_bmp_uv_zip(zip_path)
                    if dados is not None:
                        return _encode_image(dados, zip_path.stem + ".bmp", cod, subtipo)
                break

    # Fallback: _uv_preview
    preview = pasta / "_uv_preview"
    if preview.exists():
        bmps = sorted(preview.rglob("*.bmp"))
        if bmps:
            return _encode_image(bmps[0].read_bytes(), bmps[0].name, cod, subtipo)

    # Fallback: primeiro .bmp de UV encontrado em qualquer ZIP do país
    for zip_path in sorted(pasta.rglob("*.zip")):
        dados = _extrair_bmp_uv_zip(zip_path)
        if dados is not None:
            return _encode_image(dados, zip_path.stem + ".bmp", cod, subtipo)

    raise HTTPException(404, f"Nenhuma imagem UV encontrada para {cod}/{subtipo}.")


def _extrair_bmp_uv_zip(zip_path: Path) -> Optional[bytes]:
    """Lê o primeiro .bmp com 'uv' no nome de dentro de um ZIP."""
    try:
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                fname = info.filename.lower()
                if fname.endswith(".bmp") and "uv" in fname:
                    return zf.read(info.filename)
    except (zipfile.BadZipFile, KeyError, OSError):
        return None
    return None


def _encode_image(data: bytes, filename: str, cod: str, subtipo: str) -> dict:
    """Converte bytes de imagem BMP para JPEG base64 (compatível com GPT-4o)."""
    try:
        img = Image.open(io.BytesIO(data)).convert("RGB")
        out = io.BytesIO()
        img.save(out, format="JPEG", quality=85)
        b64 = base64.b64encode(out.getvalue()).decode()
        return {
            "cod": cod.upper(),
            "subtipo": subtipo,
            "filename": Path(filename).stem + ".jpg",
            "image_b64": b64,
            "mime": "image/jpeg",
        }
    except (UnidentifiedImageError, OSError, ValueError):
        # Fallback: envia BMP bruto sem conversão
        return {
            "cod": cod.upper(),
            "subtipo": subtipo,
            "filename": filename,
            "image_b64": base64.b64encode(data).decode(),
            "mime": "image/bmp",
        }


# ─── ENDPOINTS MARCAS SELECIONADAS UV ────────────────────────────────────────

MARCAS_UV_DIR = Path(
    os.environ.get(
        "AKP_MARCAS_UV_DIR",
        str(
            Path(os.environ.get("USERPROFILE", Path.home()))
            / "Desktop"
            / "Desevolvimento"
            / "dpf-database-generator-master"
            / "dpf-database-generator"
            / "imgs"
            / "marcas_selecionadas_uv_ano"
        ),
    )
)


def _parse_marcas_filename(name: str) -> Optional[dict]:
    """Extrai metadados do padrão COD_TIPO_SUBTIPO_SEQ_ANO.jpg/.psd."""
    stem = Path(name).stem
    parts = stem.split("_")
    if len(parts) < 5:
        return None
    cod = parts[0]
    tipo = parts[1]
    subtipo = parts[2]
    seq = parts[3]
    ano_raw = "_".join(parts[4:])
    ano = None if ano_raw.upper() in ("ND", "") else ano_raw
    return {"cod": cod, "tipo": tipo, "subtipo": subtipo, "seq": seq, "ano": ano, "filename": name}


@app.get("/marcas/lista")
def listar_marcas() -> dict:
    """Lista todos os arquivos de marcas UV com metadados extraídos do nome."""
    if not MARCAS_UV_DIR.exists():
        raise HTTPException(
            404, f"Pasta marcas_selecionadas_uv_ano não encontrada: {MARCAS_UV_DIR}"
        )
    resultado = []
    for f in sorted(MARCAS_UV_DIR.iterdir()):
        if f.suffix.lower() in (".jpg", ".jpeg", ".png", ".bmp", ".psd"):
            meta = _parse_marcas_filename(f.name)
            if meta:
                resultado.append(meta)
    return {"total": len(resultado), "items": resultado}


def _carregar_treinados() -> dict:
    """Lê Generator DB e retorna índice (COD, TIPO, SUBTIPO) → ano_treinado."""
    conn = sqlite3.connect(GENERATOR_DB)
    try:
        rows = conn.execute(
            "SELECT country, type, subtype, model FROM DOCUMENT_ID"
        ).fetchall()
    finally:
        conn.close()
    treinados: dict = {}
    for country, tipo, subtipo, model in rows:
        key = (country.upper(), tipo.upper(), str(subtipo))
        ano = None
        if model:
            match = re.search(r"(19|20)\d{2}", str(model))
            if match:
                ano = int(match.group())
        treinados[key] = ano
    return treinados


def _carregar_paises_confirmados_externamente() -> dict:
    """
    Lê prado_paises_novos.json / edison_paises.json (mesmos arquivos que
    `gerar_relatorio_consolidado` usa) e retorna {alpha3: "prado"/"edisontd"}
    para países onde a fonte externa confirmou pelo menos 1 documento.

    Usado para anexar ao card do Jira se o país já é confirmado por uma
    fonte oficial (PRADO/EdisonTD) como emissor desse tipo de documento —
    dá mais confiança ao dev que vai treinar o modelo de que não é erro de
    captura, é modelo novo de verdade. Se nenhum dos dois JSONs existir
    ainda (ex: rodada sem enriquecimento externo), retorna vazio — o card
    simplesmente não menciona confirmação externa, não trava nada.
    """
    confirmados: dict = {}

    def _ler(path: Path, fonte: str) -> None:
        if not path.exists():
            return
        try:
            dados = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return
        for alpha3, info in dados.items():
            if isinstance(info, dict) and info.get("total", 0) > 0:
                confirmados.setdefault(alpha3.upper(), fonte)

    _ler(REPORTS_DIR / "prado_paises_novos.json", "prado")
    _ler(REPORTS_DIR / "edison_paises.json", "edisontd")
    return confirmados


def _anos_sugeridos_por_pais() -> dict:
    """
    Devolve {alpha3: {"ano": int, "modelo": str, "fonte": "EdisonTD"}} com o ano
    do PASSAPORTE MAIS RECENTE catalogado para cada país nas fontes externas.

    POR QUE "O MAIS RECENTE" E NÃO UM CASAMENTO EXATO
    -------------------------------------------------
    O EdisonTD identifica modelos por número próprio ("003 - Model 2025");
    o nosso banco usa (país, tipo, subtipo) — ex: (AGO, P, 7). Não existe
    ligação confiável entre os dois vocabulários (é o mesmo problema que
    zerava o relatório consolidado por anos).

    Mas o processo MANUAL do analista já resolve isso por heurística: ele abre
    o país no EdisonTD e clica no passaporte mais recente. Se o documento é
    novo no bucket, é provável que corresponda ao modelo mais recente
    catalogado. Replicamos essa heurística.

    IMPORTANTE: isto é uma SUGESTÃO, não leitura direta do documento. Vai pro
    card rotulada como tal e com a fonte declarada, e NÃO é gravada como
    `model` no banco — gravar inferência como fato seria irresponsável num
    sistema que alimenta identificação de passaporte em fronteira.
    """
    sugestoes: dict = {}

    def _ler(path: Path, nome_fonte: str) -> None:
        if not path.exists():
            return
        try:
            dados = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return
        for alpha3, info in dados.items():
            if not isinstance(info, dict):
                continue
            melhor = None
            for doc in info.get("documentos") or []:
                desc = (doc.get("tipo_desc") or "").lower()
                # Só passaportes — carteira de habilitação, visto e afins não
                # servem de referência para o ano de um passaporte novo.
                if "passport" not in desc and "passaporte" not in desc:
                    continue
                ano = doc.get("ano_inicio")
                if isinstance(ano, int) and (melhor is None or ano > melhor["ano"]):
                    melhor = {
                        "ano": ano,
                        "modelo": doc.get("modelo") or doc.get("tipo_desc"),
                        "fonte": nome_fonte,
                        # Trilha de evidência — o que permite auditar a
                        # afirmação em vez de confiar nela.
                        "url_fonte": doc.get("url_fonte") or doc.get("url"),
                        "print_evidencia": doc.get("print_evidencia"),
                        "verificado_em": doc.get("verificado_em"),
                    }
            if melhor is not None:
                atual = sugestoes.get(alpha3.upper())
                if atual is None or melhor["ano"] > atual["ano"]:
                    sugestoes[alpha3.upper()] = melhor

    _ler(REPORTS_DIR / "edison_paises.json", "EdisonTD")
    _ler(REPORTS_DIR / "prado_paises_novos.json", "PRADO")
    return sugestoes


def _calcular_gaps(marcas: list, treinados: dict) -> list:
    """Compara marcas da pasta com o DB e retorna lista de gaps."""
    confirmados_externamente = _carregar_paises_confirmados_externamente()
    gaps = []
    for marca in marcas:
        key = (marca["cod"].upper(), marca["tipo"].upper(), str(marca["subtipo"]))
        ano_arquivo = int(marca["ano"]) if marca["ano"] and marca["ano"].isdigit() else None
        fonte_confirmacao = confirmados_externamente.get(marca["cod"].upper())
        extra = {
            "confirmado_externamente": fonte_confirmacao is not None,
            "fonte_confirmacao": fonte_confirmacao,
        }
        if key not in treinados:
            gaps.append({**marca, **extra, "motivo": "nao_treinado", "ano_treinado": None})
        elif ano_arquivo is None:
            # ND: ano desconhecido na pasta — precisa investigar em site externo
            gaps.append({**marca, **extra, "motivo": "ano_desconhecido", "ano_treinado": treinados[key]})
        elif treinados[key] and ano_arquivo > treinados[key]:
            gaps.append({**marca, **extra, "motivo": "versao_mais_recente", "ano_treinado": treinados[key]})
    return gaps


@app.get("/marcas/gaps")
def gaps_marcas() -> dict:
    """
    Cruza marcas_selecionadas_uv_ano com Generator DB.
    Retorna passaportes que:
    - NÃO estão no banco (nao_treinado)
    - têm ano mais recente que o treinado (versao_mais_recente)
    - têm ano desconhecido/ND na pasta (ano_desconhecido)
    """
    if not MARCAS_UV_DIR.exists():
        raise HTTPException(404, f"Pasta não encontrada: {MARCAS_UV_DIR}")
    if not GENERATOR_DB.exists():
        raise HTTPException(404, f"Generator DB não encontrado: {GENERATOR_DB}")

    # Lê todas as marcas disponíveis na pasta
    marcas: list[dict] = []
    for f in sorted(MARCAS_UV_DIR.iterdir()):
        if f.suffix.lower() in (".jpg", ".jpeg", ".png", ".bmp", ".psd"):
            meta = _parse_marcas_filename(f.name)
            if meta:
                marcas.append(meta)

    treinados = _carregar_treinados()
    gaps = _calcular_gaps(marcas, treinados)
    return {"total": len(gaps), "has_gaps": len(gaps) > 0, "gaps": gaps}


@app.get("/marcas/gaps-oracle")
def gaps_oracle() -> dict:
    """
    Gaps a partir do bucket OCI (fonte primária), em vez da pasta curada
    marcas_selecionadas_uv_ano.

    Usa o resultado de `identificar_documentos_novos_vs_db` (rodado dentro de
    POST /pipeline/run) — documentos/país+tipo+subtipo que vieram do bucket
    OCI e que NÃO batem com nada no banco local, no banco externo, nem na
    pasta `marcas_selecionadas_uv_ano`. Ou seja, essa pasta continua sendo
    usada — só que como uma referência de comparação dentro dessa checagem,
    não como a fonte que dispara o gap.

    Requer que /pipeline/run já tenha sido executado (o n8n dispara e aguarda
    a conclusão antes de chamar este endpoint) — sem isso, retorna 404.
    """
    sumario_path = REPORTS_DIR / "sumario_ultima_execucao.json"
    if not sumario_path.exists():
        raise HTTPException(
            404,
            "Nenhum sumário de execução encontrado. Rode POST /pipeline/run primeiro.",
        )

    sumario: dict = json.loads(sumario_path.read_text("utf-8"))
    docs_novos: list = sumario.get("docs_novos") or []

    treinados = _carregar_treinados()
    confirmados_externamente = _carregar_paises_confirmados_externamente()
    # Ano do passaporte mais recente do país nas fontes externas — sugestão
    # para documentos que chegam sem ano (ver _anos_sugeridos_por_pais).
    sugestoes_ano = _anos_sugeridos_por_pais()
    conn = sqlite3.connect(DB_PATH) if DB_PATH.exists() else None

    # Quarentena: documento descartado não volta a virar card no Jira.
    from pipeline.tasks.quarentena import nomes_em_quarentena  # noqa: PLC0415

    bloqueados = nomes_em_quarentena()

    gaps: list = []
    ignorados: list = []
    em_quarentena: list = []
    try:
        for doc in docs_novos:
            zip_origem = doc.get("zip_path") or ""
            if zip_origem and Path(zip_origem).name in bloqueados:
                em_quarentena.append({
                    "cod": str(doc.get("country", "XX")).upper(),
                    "tipo": str(doc.get("type", "?")),
                    "subtipo": str(doc.get("subtype", "1")),
                    "artefato": Path(zip_origem).name,
                })
                continue
            cod = str(doc.get("country", "XX")).upper()
            tipo = str(doc.get("type", "?"))
            subtipo = str(doc.get("subtype", "1"))

            row = None
            if conn is not None:
                row = conn.execute(
                    "SELECT model, status FROM DOCUMENT_ID "
                    "WHERE country=? AND type=? AND subtype=? ORDER BY id DESC LIMIT 1",
                    [cod, tipo.upper(), subtipo],
                ).fetchone()

            # Documento aparece nos ZIPs baixados (docs_novos) mas não tem
            # NENHUM registro em DOCUMENT_ID — o pipeline falhou em
            # processá-lo (ex: erro de inserção/validação). Isso é um erro
            # de verdade, não "ano desconhecido": ignora e exclui do gap.
            if row is None:
                ignorados.append({
                    "cod": cod,
                    "tipo": tipo,
                    "subtipo": subtipo,
                    "motivo": "erro_processamento",
                })
                continue

            ano, status_doc = row[0], row[1]

            # model='ND' (nunca resolvido) ou status='unusable' (OCR + IA-web
            # já tentaram e falharam) → ano ainda desconhecido, mas o
            # documento é válido — mantém no gap para uma nova tentativa de
            # busca de ano (IA-web) no próprio n8n, não exclui.
            ano_final = None if (not ano or ano == "ND") else ano
            sem_ano = ano_final is None or status_doc == "unusable"
            motivo = "ano_desconhecido" if sem_ano else "nao_treinado"

            ano_treinado = treinados.get((cod, tipo.upper(), subtipo))
            fonte_confirmacao = confirmados_externamente.get(cod)
            sug = sugestoes_ano.get(cod) or {}

            gaps.append({
                "cod": cod,
                "tipo": tipo,
                "subtipo": subtipo,
                "ano": ano_final,
                "ano_treinado": ano_treinado,
                "motivo": motivo,
                "origem": "oracle_bucket",
                # Sugestão de ano vinda da fonte externa (passaporte mais
                # recente catalogado para o país). NÃO é o ano do documento —
                # é referência para quem for treinar. Ver
                # _anos_sugeridos_por_pais para o porquê da heurística.
                "ano_sugerido_externo": sug.get("ano"),
                "modelo_sugerido_externo": sug.get("modelo"),
                "fonte_ano_sugerido": sug.get("fonte"),
                # ── Trilha de evidência (requisito DPF) ───────────────────
                # O card precisa permitir AUDITORIA: de onde veio cada
                # afirmação, quando foi verificada, e com que artefato o
                # documento foi casado. Sem isso, o card é opinião da
                # automação; com isso, é constatação verificável.
                "url_fonte_externa": sug.get("url_fonte"),
                "print_fonte_externa": sug.get("print_evidencia"),
                "verificado_em": sug.get("verificado_em"),
                "hash_perceptual": doc.get("hash"),
                # Se o país já foi confirmado pelo PRADO ou EdisonTD como
                # emissor real desse tipo de documento — dá mais confiança de
                # que é modelo novo de verdade, não erro de captura.
                "confirmado_externamente": fonte_confirmacao is not None,
                "fonte_confirmacao": fonte_confirmacao,
                # Não existe arquivo curado ainda — nome sintético só para
                # exibição no Jira/logs (COD_TIPO_SUBTIPO_NOVO_ANO).
                "filename": f"{cod}_{tipo}_{subtipo}_NOVO_{ano_final or 'ND'}.jpg",
                # Artefato bruto de origem — necessário para descartar ESTA
                # captura (e não o modelo inteiro) via /quarentena.
                "artefato": Path(zip_origem).name if zip_origem else None,
            })
    finally:
        if conn is not None:
            conn.close()

    return {
        "total": len(gaps),
        "has_gaps": len(gaps) > 0,
        "gaps": gaps,
        "ignorados": ignorados,
        "em_quarentena": em_quarentena,
    }


# ─── QUARENTENA DE ARTEFATOS ──────────────────────────────────────────────────

@app.get("/quarentena")
def listar_quarentena() -> dict:
    """Lista os artefatos descartados permanentemente, com motivo e data."""
    from pipeline.tasks.quarentena import carregar  # noqa: PLC0415

    registro = carregar()
    return {"total": len(registro), "itens": list(registro.values())}


@app.post("/quarentena/{artefato}")
def adicionar_quarentena(
    artefato: str,
    motivo: str = "descarte_manual",
    origem: str = "api",
) -> dict:
    """
    Descarta um artefato de forma permanente: ele deixa de ser baixado,
    reanalisado e de virar card no Jira nas próximas execuções.

    É isto que faz "jogar fora um documento ruim" funcionar de verdade —
    apagar o ZIP local não resolve, porque o pipeline rebaixa do bucket na
    execução seguinte.

    A chave é o NOME do artefato, então descartar uma captura ruim não cega o
    pipeline para outras capturas do mesmo modelo de passaporte.
    """
    from pipeline.tasks.quarentena import adicionar  # noqa: PLC0415

    nome = Path(artefato).name  # evita path traversal
    entrada = adicionar(nome, motivo=motivo, origem=origem)
    return {"sucesso": True, "entrada": entrada}


@app.delete("/quarentena/{artefato}")
def remover_quarentena(artefato: str) -> dict:
    """
    Tira um artefato da quarentena (recapturado, ou descarte equivocado) —
    ele volta a ser considerado nas próximas execuções.
    """
    from pipeline.tasks.quarentena import remover  # noqa: PLC0415

    nome = Path(artefato).name
    removido = remover(nome)
    if not removido:
        raise HTTPException(404, f"Artefato não está em quarentena: {nome}")
    return {"sucesso": True, "artefato": nome}


@app.get("/marcas/buscar-ano/{cod}/{tipo}/{subtipo}")
def buscar_ano_documento(cod: str, tipo: str, subtipo: str) -> dict:
    """
    Terceiro nível de fallback para descobrir o ano de um documento com
    ano desconhecido/ND na pasta de marcas (motivo "ano_desconhecido" ou
    "nao_treinado" em /marcas/gaps).

    Reaproveita `consultar_ano_documento_ia` (pipeline/tasks/consulta_ia_web.py):
    faz uma busca real na web (PRADO, EdisonTD, Keesing, FRONTEX, sites
    oficiais) via a Responses API da OpenAI, sempre retornando as fontes
    (citações) usadas, para permitir auditoria manual antes de confiar no ano
    sugerido. Usado pelo n8n para enriquecer o card do Jira antes de mandar
    o documento para anotação/treino.

    Retorna `{"encontrado": false}` se não achar nada conclusivo (nunca
    inventa um ano).
    """
    from pipeline.tasks.consulta_ia_web import consultar_ano_documento_ia

    resultado = consultar_ano_documento_ia(country=cod.upper(), tipo=tipo, subtipo=subtipo)
    if not resultado:
        return {
            "cod": cod.upper(),
            "tipo": tipo,
            "subtipo": subtipo,
            "encontrado": False,
            "ano": None,
            "confianca": None,
            "justificativa": None,
            "citacoes": [],
        }
    return {
        "cod": cod.upper(),
        "tipo": tipo,
        "subtipo": subtipo,
        "encontrado": True,
        **resultado,
    }


def _gerar_zip_marcas_pais(cod: str) -> bytes:
    """
    Monta em memória um ZIP com todos os arquivos UV (+ Wz/Ir, se existirem)
    disponíveis para o país `cod`. Compartilhado por `/marcas/zip/{cod}`
    (download manual) e `/jira/anexar-zip/{issue_key}/{cod}` (anexo automático
    no card criado pelo n8n).
    """
    cod_upper = cod.upper()
    if not MARCAS_UV_DIR.exists():
        raise HTTPException(404, f"Pasta não encontrada: {MARCAS_UV_DIR}")

    # Pastas a incluir — UV sempre; Wz e Ir se existirem no futuro
    pastas = {"UV": MARCAS_UV_DIR}
    wz_ir_pastas = [
        ("Wz", "marcas_selecionadas_wz_ano"),
        ("Ir", "marcas_selecionadas_ir_ano"),
    ]
    for tipo, nome_pasta in wz_ir_pastas:
        candidata = MARCAS_UV_DIR.parent / nome_pasta
        if candidata.exists():
            pastas[tipo] = candidata

    buf = io.BytesIO()
    encontrados: list[str] = []
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for tipo, pasta in pastas.items():
            for f in sorted(pasta.iterdir()):
                prefix = cod_upper + "_"
                if f.suffix.lower() in (".jpg", ".jpeg", ".png", ".bmp") and f.name.upper().startswith(prefix):
                    zf.write(f, arcname=f"{tipo}/{f.name}")
                    encontrados.append(f.name)

    if not encontrados:
        raise HTTPException(404, f"Nenhum arquivo encontrado para o país: {cod_upper}")

    buf.seek(0)
    return buf.read()


@app.get("/marcas/zip/{cod}")
def zip_marcas_pais(cod: str):
    """
    Retorna ZIP com todos os arquivos UV disponíveis para o país (cod).
    Usado para anexar ao card Jira quando o ano é desconhecido.
    Quando existirem pastas Wz e Ir, elas também serão incluídas automaticamente.
    """
    from fastapi.responses import Response  # noqa: PLC0415 -- already imported at top

    cod_upper = cod.upper()
    conteudo = _gerar_zip_marcas_pais(cod)
    return Response(
        content=conteudo,
        media_type="application/zip",
        headers={"Content-Disposition": f"attachment; filename={cod_upper}_marcas.zip"},
    )


def _find_canal_file(base_dir: Path, stem: str) -> Optional[Path]:
    """Procura um arquivo `{stem}.{ext}` (qualquer extensão de imagem) em `base_dir`."""
    if not base_dir.exists():
        return None
    for ext in (".jpg", ".jpeg", ".png", ".bmp"):
        candidate = base_dir / f"{stem}{ext}"
        if candidate.exists():
            return candidate
    matches = sorted(base_dir.glob(f"{stem}.*"))
    return matches[0] if matches else None


def _extrair_canais_do_mesmo_zip(
    cod: str,
    work_dir: Path,
    tipo: Optional[str] = None,
    subtipo: Optional[str] = None,
) -> dict:
    """
    Extrai as camadas Wh/Uv/Ir das capturas brutas da OCI em
    `DOWNLOADS_DIR/{cod}`, garantindo que TODAS venham do MESMO ZIP.

    BUG CORRIGIDO (2026-07): a versão anterior (`_buscar_canal_em_downloads`)
    era chamada uma vez por canal e, em cada chamada, varria os ZIPs do país e
    parava no PRIMEIRO que tivesse aquele canal. Como as buscas eram
    independentes, o Wh podia sair de um ZIP e o Uv de outro — ou seja, de
    DOCUMENTOS DIFERENTES. O resultado era um PSD com a camada de luz branca
    de um passaporte e a UV de outro (foi o que apareceu no GIMP no caso
    `AUS_ICAO_Ak_Err_12_...`: WH sem nenhuma relação com o UV). Além disso, a
    escolha do ZIP ignorava tipo/subtipo — pegava qualquer captura do país.

    Agora:
      1. Prioriza ZIPs cujo nome começa com `{cod}_{tipo}_{subtipo}_`, que é a
         convenção real dos artefatos (ex: `AUS_ICAO_Ak_Err_12_...zip`), então
         o rascunho corresponde ao documento do card — não a um vizinho.
      2. Extrai os três canais de um único ZIP. Se o ZIP escolhido não tiver
         os três, tenta o próximo candidato inteiro em vez de completar com
         pedaços de outro.
      3. Nunca mistura camadas de ZIPs diferentes. Se nenhum ZIP tiver os três
         canais, devolve o melhor ZIP parcial encontrado — e o portão de
         qualidade (`qualidade_camadas`) reprova por camada ausente, com
         motivo explícito, em vez de gerar um PSD silenciosamente errado.

    Returns:
        {"Wh": Path|None, "Uv": Path|None, "Ir": Path|None,
         "zip": str|None, "casou_tipo_subtipo": bool}
    """
    from pipeline.tasks.validation_tasks import classificar_canal  # noqa: PLC0415

    vazio = {"Wh": None, "Uv": None, "Ir": None, "zip": None, "casou_tipo_subtipo": False}
    pasta_pais = DOWNLOADS_DIR / cod.upper()
    if not pasta_pais.exists():
        return vazio

    zips = sorted(pasta_pais.rglob("*.zip"))
    if not zips:
        return vazio

    # Ordena candidatos: os que casam país+tipo+subtipo primeiro.
    prefixo_exato = None
    if tipo and subtipo:
        prefixo_exato = f"{cod}_{tipo}_{subtipo}_".upper()
    casam = [z for z in zips if prefixo_exato and z.name.upper().startswith(prefixo_exato)]
    resto = [z for z in zips if z not in casam]
    candidatos = [(z, True) for z in casam] + [(z, False) for z in resto]

    melhor = vazio
    for zip_path, casou in candidatos:
        try:
            with zipfile.ZipFile(zip_path) as zf:
                encontrados: dict = {}
                for name in zf.namelist():
                    bname = Path(name).name
                    if not bname.lower().endswith(".bmp"):
                        continue
                    canal = classificar_canal(bname)
                    # Primeiro arquivo de cada canal dentro deste ZIP.
                    if canal and canal not in encontrados:
                        encontrados[canal] = (name, bname)

                if not encontrados:
                    continue

                atual = {
                    "zip": zip_path.name,
                    "casou_tipo_subtipo": casou,
                    "Wh": None, "Uv": None, "Ir": None,
                }
                completo = all(c in encontrados for c in ("Wh", "Uv", "Ir"))
                # Só materializa em disco quando vale a pena (ZIP completo, ou
                # melhor parcial que o já guardado) — evita escrever BMPs de
                # dezenas de ZIPs descartados.
                parciais_atual = len(encontrados)
                parciais_melhor = sum(1 for c in ("Wh", "Uv", "Ir") if melhor.get(c))
                if not completo and parciais_atual <= parciais_melhor:
                    continue

                for canal, (name, bname) in encontrados.items():
                    destino = work_dir / f"{canal.lower()}_{cod.upper()}_{bname}"
                    destino.write_bytes(zf.read(name))
                    atual[canal] = destino

                melhor = atual
                if completo:
                    return melhor
        except Exception:
            continue

    return melhor


@app.post("/marcas/gerar-rascunho/{filename}")
def gerar_rascunho_psd_endpoint(filename: str) -> dict:
    """
    Gera um PSD de rascunho (BASE + UV + IR + camada `0_FIBRAS_UV_OK` já com um
    rascunho automático das marcas, via OpenCV) para o item de
    `marcas_selecionadas_uv_ano` identificado por `filename`.

    Chamado pelo n8n logo após a criação do card no Jira, para que o rascunho
    já esteja pronto em ANOTACAO_DIR quando o dev for anotar no GIMP.
    """
    import tempfile  # noqa: PLC0415

    from pipeline.config import ANOTACAO_DIR  # noqa: PLC0415
    from pipeline.tasks.annotation_tasks import (  # noqa: PLC0415
        QualidadeInsuficienteError,
        gerar_rascunho_psd,
    )

    safe = Path(filename).name  # evita path traversal
    uv_path = MARCAS_UV_DIR / safe

    meta = _parse_marcas_filename(safe) or {}
    stem = Path(safe).stem
    wz_dir = MARCAS_UV_DIR.parent / "marcas_selecionadas_wz_ano"
    ir_dir = MARCAS_UV_DIR.parent / "marcas_selecionadas_ir_ano"
    wz_path = _find_canal_file(wz_dir, stem)
    ir_path = _find_canal_file(ir_dir, stem)

    base_origem = "wz_curado"
    work_dir = Path(tempfile.mkdtemp(prefix="akp_rascunho_"))
    cod = meta.get("cod", stem.split("_")[0])

    # Se qualquer canal estiver faltando na curadoria, extrai o que falta das
    # capturas brutas da OCI — mas TODOS do mesmo ZIP, casando tipo/subtipo
    # (ver `_extrair_canais_do_mesmo_zip`). Antes cada canal era buscado
    # separadamente, o que podia juntar camadas de documentos diferentes.
    uv_origem = "uv_curado"
    ir_origem = "ir_curado" if ir_path else "ausente"
    brutos: dict = {}
    if not uv_path.exists() or not wz_path or not ir_path:
        brutos = _extrair_canais_do_mesmo_zip(
            cod, work_dir, tipo=meta.get("tipo"), subtipo=meta.get("subtipo")
        )

    if not uv_path.exists():
        if not brutos.get("Uv"):
            raise HTTPException(
                404,
                f"Arquivo UV não encontrado (nem em {MARCAS_UV_DIR}, nem em DOWNLOADS_DIR): {safe}",
            )
        uv_path = brutos["Uv"]
        uv_origem = "downloads_oci"

    if not wz_path:
        wz_path = brutos.get("Wh")
        base_origem = "downloads_oci"

    if not ir_path:
        ir_path = brutos.get("Ir")
        ir_origem = "downloads_oci" if ir_path else "ausente"

    if not wz_path:
        raise HTTPException(
            422,
            f"Nenhuma imagem base encontrada para '{stem}' (nem em {wz_dir}, "
            f"nem em DOWNLOADS_DIR).",
        )

    try:
        psd_path = gerar_rascunho_psd(
            nome_grupo=stem,
            wh_path=wz_path,
            uv_path=uv_path,
            ir_path=ir_path,
            out_dir=ANOTACAO_DIR,
            tmp_dir=work_dir,
        )
    except QualidadeInsuficienteError as exc:
        # 422: o pedido faz sentido, mas o material não tem qualidade para
        # anotação. Devolve os motivos para o n8n registrar no card em vez de
        # virar um 500 genérico — a ação aqui é recapturar/descartar, não
        # tentar de novo.
        from pipeline.config import QUARENTENA_AUTOMATICA  # noqa: PLC0415

        quarentenado = False
        if QUARENTENA_AUTOMATICA and brutos.get("zip"):
            from pipeline.tasks.quarentena import MOTIVO_QUALIDADE, adicionar  # noqa: PLC0415

            adicionar(
                brutos["zip"],
                motivo=MOTIVO_QUALIDADE,
                detalhes=exc.resultado.problemas,
                origem="portao_qualidade",
            )
            quarentenado = True

        raise HTTPException(
            422,
            {
                "erro": "qualidade_insuficiente",
                "grupo": stem,
                "problemas": exc.resultado.problemas,
                "avisos": exc.resultado.avisos,
                "metricas": {c: m.resumo() for c, m in exc.resultado.metricas.items()},
                "zip_origem": brutos.get("zip"),
                "quarentenado": quarentenado,
                # Quando não houve quarentena automática, este é o comando para
                # descartar de vez, se o dev confirmar que a captura é ruim.
                "para_descartar": (
                    f"POST /quarentena/{brutos['zip']}" if brutos.get("zip") and not quarentenado
                    else None
                ),
            },
        ) from exc
    except Exception as exc:
        raise HTTPException(500, f"Falha ao gerar rascunho para '{stem}': {exc}") from exc

    qualidade = getattr(gerar_rascunho_psd, "ultima_qualidade", None)
    return {
        "sucesso": True,
        "filename": safe,
        "psd_path": str(psd_path),
        "tinha_ir": ir_path is not None,
        "origem_base": base_origem,
        "origem_uv": uv_origem,
        "origem_ir": ir_origem,
        # Rastreabilidade do pareamento: de qual ZIP as camadas brutas saíram e
        # se ele realmente casava tipo/subtipo do documento do card.
        "zip_origem": brutos.get("zip"),
        "zip_casou_tipo_subtipo": brutos.get("casou_tipo_subtipo"),
        "qualidade_avisos": qualidade.avisos if qualidade else [],
    }


@app.get("/marcas/imagem/{filename}")
def get_marca_imagem(filename: str) -> dict:
    """Retorna imagem de marca UV como JPEG base64, pronta para GPT-4o Vision."""
    safe = Path(filename).name  # evita path traversal
    filepath = MARCAS_UV_DIR / safe
    if not filepath.exists():
        raise HTTPException(404, f"Arquivo não encontrado: {safe}")
    if filepath.suffix.lower() == ".psd":
        raise HTTPException(422, "Arquivo PSD não suportado — converta para JPG primeiro.")
    data = filepath.read_bytes()
    meta = _parse_marcas_filename(safe) or {}
    return _encode_image(data, safe, meta.get("cod", "XX"), meta.get("subtipo", "1"))


# ─── ENDPOINTS JIRA CONSULTA ──────────────────────────────────────────────────

def _jira_cfg() -> tuple[str, str, str, str]:
    """Lê credenciais Jira em tempo de execução (não na inicialização do módulo)."""
    return (
        os.environ.get("AKP_JIRA_DOMAIN", "akiyama-dev-team.atlassian.net"),
        os.environ.get("AKP_JIRA_EMAIL", ""),
        os.environ.get("AKP_JIRA_TOKEN", ""),
        os.environ.get("AKP_JIRA_PROJECT", "TP"),
    )


@app.get("/jira/cards/{cod}")
def buscar_cards_jira(cod: str) -> dict:
    """
    Busca issues no Jira com o código do país no título.
    Retorna lista de cards existentes para evitar duplicatas.
    """
    jira_domain, jira_email, jira_token, jira_project = _jira_cfg()
    if not jira_email or not jira_token:
        raise HTTPException(
            503, "Credenciais Jira não configuradas (AKP_JIRA_EMAIL / AKP_JIRA_TOKEN)."
        )

    # /rest/api/3/issue/search retorna 404/410 nesta instância Jira.
    # Usa issue/picker que é a única API de busca funcional disponível.
    jql = f"project={jira_project}"
    params = urllib.parse.urlencode({
        "currentJQL": jql,
        "query": cod.upper(),
        "showSubTaskParent": "true",
    })
    url = f"https://{jira_domain}/rest/api/3/issue/picker?{params}"

    cred = base64.b64encode(f"{jira_email}:{jira_token}".encode()).decode()
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Basic {cred}",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:  # nosec
            data = json.loads(resp.read())
    except Exception as exc:
        raise HTTPException(502, f"Erro ao consultar Jira: {exc}") from exc

    # Coleta issues de todas as seções (histórico + pesquisa atual).
    # Exige apenas o código do país no resumo — NÃO exige o prefixo [AK-PASS],
    # pois muitos cards de treinamento existentes foram criados manualmente
    # (ex: "Treinamento de novos documentos País CHL: Chile") sem esse prefixo,
    # que só é usado pelos cards gerados automaticamente pelo n8n. Exigir o
    # prefixo causava falso-negativo: o checker dizia "0 cards" para países
    # que já tinham card de treinamento manual, arriscando duplicar.
    raw_issues: list[dict] = []
    for section in data.get("sections", []):
        raw_issues.extend(section.get("issues", []))

    # Precisa ser o código como palavra isolada (\b...\b), não substring solta —
    # ex: "CRI" não pode casar dentro de "CRISTÓVÃO" (KNA/São Cristóvão e Neves).
    padrao_cod = re.compile(rf"\b{re.escape(cod.upper())}\b")

    seen: set[str] = set()
    issues = []
    for i in raw_issues:
        key = i.get("key", "")
        summ = i.get("summaryText", i.get("summary", ""))
        if key not in seen and padrao_cod.search(summ.upper()):
            seen.add(key)
            issues.append({"key": key, "summary": summ})
    return {"cod": cod.upper(), "total": len(issues), "issues": issues}


class JiraIssuePayload(BaseModel):
    """Payload para criação de issue no Jira."""

    summary: str
    description: str
    labels: Optional[List[str]] = []


@app.post("/jira/criar")
def criar_card_jira(payload: JiraIssuePayload) -> dict:
    """
    Cria uma issue no Jira com summary, description e labels.
    Usado pelo n8n em vez do nó nativo para evitar problemas de credencial.
    """
    jira_domain, jira_email, jira_token, jira_project = _jira_cfg()
    if not jira_email or not jira_token:
        raise HTTPException(
            503, "Credenciais Jira não configuradas (AKP_JIRA_EMAIL / AKP_JIRA_TOKEN)."
        )

    url = f"https://{jira_domain}/rest/api/3/issue"
    body = {
        "fields": {
            "project": {"key": jira_project},
            "issuetype": {"name": "Task"},
            "summary": payload.summary,
            "customfield_10676": {"id": "10517"},  # Unidade de negócio: Openbio
            "description": {
                "type": "doc",
                "version": 1,
                "content": [
                    {
                        "type": "paragraph",
                        "content": [{"type": "text", "text": payload.description}],
                    }
                ],
            },
            "labels": payload.labels or [],
        }
    }

    cred = base64.b64encode(f"{jira_email}:{jira_token}".encode()).decode()
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        method="POST",
        headers={
            "Authorization": f"Basic {cred}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:  # nosec
            data = json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise HTTPException(exc.code, f"Jira retornou {exc.code}: {detail}") from exc
    except Exception as exc:
        raise HTTPException(502, f"Erro ao criar issue no Jira: {exc}") from exc

    return {"key": data.get("key"), "id": data.get("id"), "self": data.get("self")}


def _anexar_arquivo_jira(issue_key: str, filename: str, conteudo: bytes, content_type: str) -> None:
    """
    POST genérico de anexo pro Jira (`/rest/api/3/issue/{key}/attachments`),
    compartilhado por `/jira/anexar-zip` e pelo watcher de anotações
    concluídas (`_processar_anotacao_concluida`).
    """
    jira_domain, jira_email, jira_token, _ = _jira_cfg()
    if not jira_email or not jira_token:
        raise HTTPException(
            503, "Credenciais Jira não configuradas (AKP_JIRA_EMAIL / AKP_JIRA_TOKEN)."
        )

    boundary = uuid.uuid4().hex
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: {content_type}\r\n\r\n"
    ).encode() + conteudo + f"\r\n--{boundary}--\r\n".encode()

    url = f"https://{jira_domain}/rest/api/3/issue/{issue_key}/attachments"
    cred = base64.b64encode(f"{jira_email}:{jira_token}".encode()).decode()
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Basic {cred}",
            "X-Atlassian-Token": "no-check",  # obrigatório pro Jira aceitar anexos via API
            "Accept": "application/json",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:  # nosec
            resp.read()  # consome a resposta antes de fechar a conexão
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise HTTPException(exc.code, f"Jira retornou {exc.code} ao anexar '{filename}': {detail}") from exc
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Erro ao anexar '{filename}' no Jira: {exc}") from exc


@app.post("/jira/anexar-zip/{issue_key}/{cod}")
def anexar_zip_jira(issue_key: str, cod: str) -> dict:
    """
    Anexa ao card recém-criado (`issue_key`) um ZIP com as imagens do
    passaporte novo (`cod`) a ser treinado — reaproveita `_gerar_zip_marcas_pais`
    (mesma lógica de `/marcas/zip/{cod}`).

    Chamado pelo n8n logo após `/jira/criar`, só no caminho de qualidade boa
    (MODELO_NOVO/CONFIRMADO), para o dev já receber o material bruto junto
    com o card em vez de precisar procurar os arquivos manualmente.
    """
    conteudo = _gerar_zip_marcas_pais(cod)
    filename = f"{cod.upper()}_marcas.zip"
    _anexar_arquivo_jira(issue_key, filename, conteudo, "application/zip")
    return {"issue_key": issue_key, "cod": cod.upper(), "anexado": True, "filename": filename}


@app.post("/jira/anexar-evidencia/{issue_key}/{cod}")
def anexar_evidencia_jira(issue_key: str, cod: str) -> dict:
    """
    Anexa ao card as EVIDÊNCIAS da fonte externa: o print da página do modelo
    no EdisonTD/PRADO e um resumo em texto com a URL verificável.

    POR QUE EXISTE
    --------------
    Requisito trazido pela Polícia Federal (2026-07-30): o card precisa
    comprovar que a informação é real e auditável, não uma afirmação da
    automação. Num sistema que alimenta identificação de passaporte em
    fronteira, "a IA classificou como modelo novo" não é suficiente — quem
    recebe precisa poder verificar a origem.

    O print é essencial e não apenas o link: sites mudam, saem do ar e
    reorganizam URLs. A captura registra o que a automação viu e quando,
    preservando a evidência mesmo que a fonte mude depois.

    Anexa o que existir; não falha se não houver print (o card ainda tem a URL
    no corpo). Idempotente do ponto de vista do Jira — reanexar cria uma nova
    versão do anexo, não quebra.
    """
    from pipeline.config import EVIDENCIAS_DIR  # noqa: PLC0415

    cod_upper = cod.upper()
    sugestoes = _anos_sugeridos_por_pais()
    sug = sugestoes.get(cod_upper)

    if not sug:
        return {
            "issue_key": issue_key,
            "cod": cod_upper,
            "anexado": False,
            "motivo": (
                "Nenhuma evidência de fonte externa para este país — o ano não "
                "foi encontrado no EdisonTD/PRADO (pode ser país sem modelo "
                "datado, ou fonte inacessível)."
            ),
        }

    anexados: list = []

    # 1) Print da página da fonte.
    caminho_print = sug.get("print_evidencia")
    if caminho_print and Path(caminho_print).is_file():
        dados = Path(caminho_print).read_bytes()
        nome = f"{cod_upper}_evidencia_{sug.get('fonte', 'fonte')}.png"
        _anexar_arquivo_jira(issue_key, nome, dados, "image/png")
        anexados.append(nome)

    # 2) Resumo em texto — legível sem abrir imagem, e serve de registro
    #    permanente da procedência caso o anexo de imagem se perca.
    resumo = (
        "EVIDÊNCIA DE FONTE EXTERNA\n"
        "==========================\n\n"
        f"País (Alpha-3)   : {cod_upper}\n"
        f"Fonte            : {sug.get('fonte')}\n"
        f"Modelo de referência: {sug.get('modelo')}\n"
        f"Ano de referência: {sug.get('ano')}\n"
        f"URL verificável  : {sug.get('url_fonte')}\n"
        f"Verificado em    : {sug.get('verificado_em')}\n\n"
        "COMO INTERPRETAR\n"
        "----------------\n"
        "O ano acima é o do PASSAPORTE MAIS RECENTE catalogado para este país\n"
        "na fonte oficial indicada. É uma REFERÊNCIA, não leitura direta do\n"
        "documento capturado no bucket — a fonte externa identifica modelos\n"
        "por numeração própria, sem correspondência direta com o subtipo do\n"
        "nosso banco. O ano definitivo deve ser confirmado na anotação.\n\n"
        "Esta é a mesma heurística usada na análise manual: abrir o país na\n"
        "fonte e tomar o modelo mais recente como referência.\n"
    )
    nome_resumo = f"{cod_upper}_evidencia_procedencia.txt"
    _anexar_arquivo_jira(
        issue_key, nome_resumo, resumo.encode("utf-8"), "text/plain; charset=utf-8"
    )
    anexados.append(nome_resumo)

    return {
        "issue_key": issue_key,
        "cod": cod_upper,
        "anexado": True,
        "arquivos": anexados,
        "url_fonte": sug.get("url_fonte"),
        "print_disponivel": bool(caminho_print and Path(caminho_print).is_file()),
        "evidencias_dir": str(EVIDENCIAS_DIR),
    }


@app.post("/anotacao/registrar-mapa/{issue_key}/{filename}")
def registrar_mapa_anotacao(issue_key: str, filename: str) -> dict:
    """
    Registra, num sidecar JSON em `ANOTACAO_MAPA_DIR`, qual card do Jira
    corresponde ao rascunho PSD de `filename` (o mesmo filename usado em
    `/marcas/gerar-rascunho/{filename}`).

    Chamado pelo n8n logo após `/jira/criar`, em paralelo com
    `Gerar Rascunho PSD` — como os dois saem de `Prepara Dados Jira`, o
    issue_key só existe depois que `Cria Issue Jira` retorna, então esse
    mapeamento é gravado à parte para o watcher de anotações concluídas
    (`_watch_anotacoes_concluidas`) usar depois, quando o dev finalizar a
    polida manual no GIMP e mover o PSD para `ANOTACAO_DIR/concluido/`.
    """
    from pipeline.config import ANOTACAO_MAPA_DIR  # noqa: PLC0415

    safe = Path(filename).name  # evita path traversal
    stem = Path(safe).stem
    ANOTACAO_MAPA_DIR.mkdir(parents=True, exist_ok=True)
    mapa_path = ANOTACAO_MAPA_DIR / f"{stem}.json"
    mapa_path.write_text(
        json.dumps({"issue_key": issue_key, "filename": safe, "stem": stem}, ensure_ascii=False),
        encoding="utf-8",
    )
    return {"registrado": True, "stem": stem, "issue_key": issue_key}


def _processar_anotacao_concluida(psd_path: Path) -> None:
    """
    Processa um PSD encontrado em `ANOTACAO_DIR/concluido/`: localiza o
    mapeamento (issue_key) gravado por `/anotacao/registrar-mapa`, anexa o
    arquivo ao card do Jira, e move o PSD para `ANOTACAO_DIR/enviado/`.

    Sem mapeamento correspondente, o arquivo é deixado no lugar (não há
    card pra anexar ainda) e o ciclo seguinte tenta de novo.
    """
    from pipeline.config import ANOTACAO_ENVIADO_DIR, ANOTACAO_MAPA_DIR  # noqa: PLC0415

    stem = psd_path.stem
    stem_busca = stem[: -len("_rascunho")] if stem.endswith("_rascunho") else stem
    mapa_path = ANOTACAO_MAPA_DIR / f"{stem_busca}.json"
    if not mapa_path.exists():
        print(f"[watch_anotacoes] sem mapeamento para '{psd_path.name}' ainda, tenta no próximo ciclo.")
        return

    info = json.loads(mapa_path.read_text(encoding="utf-8"))
    issue_key = info.get("issue_key")
    if not issue_key:
        return

    try:
        conteudo = psd_path.read_bytes()
        _anexar_arquivo_jira(issue_key, psd_path.name, conteudo, "image/vnd.adobe.photoshop")
    except Exception as exc:  # pylint: disable=broad-exception-caught
        print(f"[watch_anotacoes] falha ao anexar '{psd_path.name}' no card {issue_key}: {exc}")
        return

    ANOTACAO_ENVIADO_DIR.mkdir(parents=True, exist_ok=True)
    psd_path.rename(ANOTACAO_ENVIADO_DIR / psd_path.name)
    mapa_path.unlink(missing_ok=True)
    print(f"[watch_anotacoes] anexado '{psd_path.name}' ao card {issue_key} e movido para enviado/.")


def _watch_anotacoes_concluidas(poll_interval: int) -> None:
    """
    Loop em background (thread daemon): a cada `poll_interval` segundos,
    varre `ANOTACAO_DIR/concluido/` — pasta onde o dev move manualmente o
    PSD depois de "dar a polida" no GIMP — e anexa cada PSD encontrado ao
    card correspondente no Jira.
    """
    import time  # noqa: PLC0415

    from pipeline.config import ANOTACAO_CONCLUIDO_DIR  # noqa: PLC0415

    ANOTACAO_CONCLUIDO_DIR.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            for psd_file in sorted(ANOTACAO_CONCLUIDO_DIR.glob("*.psd")):
                _processar_anotacao_concluida(psd_file)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            print(f"[watch_anotacoes] erro no ciclo de varredura: {exc}")
        time.sleep(poll_interval)


@app.on_event("startup")
def _iniciar_watcher_anotacoes() -> None:
    """Inicia o watcher de ANOTACAO_DIR/concluido/ em thread daemon separada."""
    from pipeline.config import ANOTACAO_WATCH_INTERVAL  # noqa: PLC0415

    threading.Thread(
        target=_watch_anotacoes_concluidas, args=(ANOTACAO_WATCH_INTERVAL,), daemon=True
    ).start()


# ─── ENDPOINTS DASHBOARD (React dashboard-ui) ────────────────────────────────

class StatusUpdatePayload(BaseModel):
    """Payload do PUT /dashboard/documents/{id}/status."""

    status: str


@app.get("/dashboard/stats")
def dashboard_stats() -> dict:
    """Estatísticas agregadas do banco (usado pela página Overview)."""
    if not DB_PATH.exists():
        raise HTTPException(404, f"Banco de dados não encontrado: {DB_PATH}")

    conn = sqlite3.connect(DB_PATH)
    try:
        total    = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID").fetchone()[0]
        paises   = conn.execute(
            "SELECT COUNT(DISTINCT country) FROM DOCUMENT_ID"
        ).fetchone()[0]
        sem_data = conn.execute(
            "SELECT COUNT(*) FROM DOCUMENT_ID WHERE model = 'ND'"
        ).fetchone()[0]
        inuteis  = conn.execute(
            "SELECT COUNT(*) FROM DOCUMENT_ID WHERE status = 'unusable'"
        ).fetchone()[0]

        por_status: dict = {}
        for status, count in conn.execute(
            "SELECT status, COUNT(*) FROM DOCUMENT_ID GROUP BY status"
        ).fetchall():
            por_status[status or "desconhecido"] = count

        top_paises = [
            {"country": country, "total": count}
            for country, count in conn.execute(
                "SELECT country, COUNT(*) c FROM DOCUMENT_ID "
                "GROUP BY country ORDER BY c DESC LIMIT 20"
            ).fetchall()
        ]
    finally:
        conn.close()

    docs_novos = 0
    try:
        docs_novos = len(get_modelos_novos())
    except HTTPException:
        pass  # relatório de erros ou banco do generator ainda não gerados

    return {
        "total": total,
        "paises": paises,
        "sem_data": sem_data,
        "inuteis": inuteis,
        "por_status": por_status,
        "docs_novos": docs_novos,
        "top_paises": top_paises,
    }


@app.get("/dashboard/documents")
def dashboard_documents(
    page: int = 1,
    limit: int = 50,
    country: Optional[str] = None,
    status: Optional[str] = None,
    year: Optional[str] = None,
) -> dict:
    """Lista paginada de documentos do banco, com filtros por país/status/ano."""
    if not DB_PATH.exists():
        raise HTTPException(404, f"Banco de dados não encontrado: {DB_PATH}")

    page  = max(1, page)
    limit = max(1, min(limit, 200))

    where: list = []
    params: list = []
    if country:
        where.append("country = ?")
        params.append(country.upper())
    if status:
        where.append("status = ?")
        params.append(status)
    if year:
        where.append("model = ?")
        params.append(year)
    clause = f"WHERE {' AND '.join(where)}" if where else ""

    conn = sqlite3.connect(DB_PATH)
    try:
        total = conn.execute(
            f"SELECT COUNT(*) FROM DOCUMENT_ID {clause}", params
        ).fetchone()[0]
        offset = (page - 1) * limit
        rows = conn.execute(
            f"""
            SELECT id, country, type, subtype, model, status
            FROM DOCUMENT_ID {clause}
            ORDER BY country, type, subtype
            LIMIT ? OFFSET ?
            """,
            [*params, limit, offset],
        ).fetchall()
        countries = [
            r[0] for r in conn.execute(
                "SELECT DISTINCT country FROM DOCUMENT_ID ORDER BY country"
            ).fetchall()
        ]
        years = [
            r[0] for r in conn.execute(
                "SELECT DISTINCT model FROM DOCUMENT_ID WHERE model IS NOT NULL ORDER BY model DESC"
            ).fetchall()
        ]
    finally:
        conn.close()

    items = [
        {"id": r[0], "country": r[1], "type": r[2], "subtype": r[3], "year": r[4], "status": r[5]}
        for r in rows
    ]
    pages = max(1, (total + limit - 1) // limit)

    return {
        "total": total,
        "page": page,
        "limit": limit,
        "pages": pages,
        "items": items,
        "countries": countries,
        "years": years,
    }


@app.put("/dashboard/documents/{doc_id}/status")
def dashboard_update_status(doc_id: int, payload: StatusUpdatePayload) -> dict:
    """Atualiza o status de um documento (ex: active, unusable, review)."""
    if not DB_PATH.exists():
        raise HTTPException(404, f"Banco de dados não encontrado: {DB_PATH}")

    conn = sqlite3.connect(DB_PATH)
    try:
        cur = conn.execute(
            "UPDATE DOCUMENT_ID SET status = ? WHERE id = ?", (payload.status, doc_id)
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(404, f"Documento {doc_id} não encontrado.")
    finally:
        conn.close()
    return {"id": doc_id, "status": payload.status}


@app.get("/dashboard/gallery")
def dashboard_gallery_countries() -> list:
    """Lista os países com imagens disponíveis em marcas_selecionadas_uv_ano."""
    if not MARCAS_UV_DIR.exists():
        raise HTTPException(404, f"Pasta não encontrada: {MARCAS_UV_DIR}")
    codigos: set = set()
    for f in MARCAS_UV_DIR.iterdir():
        if f.suffix.lower() in (".jpg", ".jpeg", ".png", ".bmp"):
            meta = _parse_marcas_filename(f.name)
            if meta:
                codigos.add(meta["cod"].upper())
    return sorted(codigos)


@app.get("/dashboard/gallery/{country}")
def dashboard_gallery_images(country: str) -> list:
    """Lista os nomes de arquivo de imagem disponíveis para um país."""
    if not MARCAS_UV_DIR.exists():
        raise HTTPException(404, f"Pasta não encontrada: {MARCAS_UV_DIR}")
    country_up = country.upper()
    return sorted(
        f.name for f in MARCAS_UV_DIR.iterdir()
        if f.suffix.lower() in (".jpg", ".jpeg", ".png", ".bmp")
        and f.name.split("_")[0].upper() == country_up
    )


@app.get("/dashboard/gallery/{country}/{filename}")
def dashboard_gallery_image(country: str, filename: str):
    """Serve o arquivo de imagem bruto para uso em <img src=...> no front-end."""
    safe_name = Path(filename).name  # evita path traversal
    filepath = MARCAS_UV_DIR / safe_name
    if not filepath.exists() or not safe_name.upper().startswith(f"{country.upper()}_"):
        raise HTTPException(404, f"Imagem não encontrada: {safe_name}")
    media_types = {
        ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
        ".png": "image/png", ".bmp": "image/bmp",
    }
    media_type = media_types.get(filepath.suffix.lower(), "application/octet-stream")
    return Response(content=filepath.read_bytes(), media_type=media_type)


@app.get("/dashboard/reports/errors")
def dashboard_error_report(country: Optional[str] = None) -> list:
    """Lista erros ICAO/NO_ICAO por país a partir do relatório gerado pelo pipeline."""
    relatorio_path = REPORTS_DIR / "contagem_erros_icao_no_icao.json"
    if not relatorio_path.exists():
        return []

    relatorio: dict = json.loads(relatorio_path.read_text("utf-8"))
    linhas = []
    for pais, tipos in relatorio.items():
        if country and pais.upper() != country.upper():
            continue
        for tipo, codigos in tipos.items():
            for codigo, count in codigos.items():
                linhas.append({"country": pais, "type": tipo, "code": codigo, "count": count})
    return linhas
