"""
Tasks de relatórios:
- Relatório JSON de erros por país (ICAO / NO_ICAO)
- Galeria HTML de imagens UV
- Relatório final consolidado por status de documento
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import webbrowser
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import List, Optional, Tuple

from prefect import get_run_logger, task

from pipeline.config import DB_PATH, DOWNLOADS_DIR, PATH_PAISES_ISO, REPORTS_DIR


# ─── RELATÓRIO DE ERROS POR PAÍS ──────────────────────────────────────────────

@task(name="gerar_relatorio_erros_json")
def gerar_relatorio_erros_json(
    lista_artefatos: List[str],
    output_path: Optional[Path] = None,
) -> Path:
    """
    Conta erros por país e tipo (ICAO/NO_ICAO) e salva o resultado em JSON.
    """
    logger = get_run_logger()
    output_path = Path(output_path) if output_path else REPORTS_DIR / "contagem_erros_icao_no_icao.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    contagem: dict = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))

    for arquivo in lista_artefatos:
        arquivo = arquivo.strip()
        if not arquivo:
            continue

        if "_ICAO_" in arquivo:
            match = re.match(r"^([A-Za-z]{3})_ICAO_.*_Err_(\d+)_.*", arquivo)
            if match:
                pais = match.group(1).strip()
                erro = match.group(2).strip()
                contagem[pais]["ICAO"][erro] += 1

        elif "_NO_ICAO_" in arquivo:
            partes = arquivo.split("_")
            if len(partes) >= 4:
                pais = partes[0].strip()
                termo = partes[3].strip()
                contagem[pais]["NO_ICAO"][termo] += 1

    # Converte defaultdict em dict comum para serialização
    resultado = json.loads(json.dumps(contagem))
    output_path.write_text(json.dumps(resultado, ensure_ascii=False, indent=4), encoding="utf-8")
    logger.info(f"[REL] Relatório de erros salvo em: {output_path} ({len(resultado)} países)")
    return output_path


# ─── EXTRAÇÃO DE BMPS UV ─────────────────────────────────────────────────────

def _extrair_bmps_uv(pasta_base: Path, saida_uv: str = "_uv_preview") -> Tuple[List[Path], Path]:
    """Extrai arquivos BMP com 'uv' no nome de todos os ZIPs em pasta_base."""
    out = pasta_base / saida_uv
    out.mkdir(parents=True, exist_ok=True)

    if not pasta_base.exists():
        return [], out

    extraidos: List[Path] = []

    for zip_path in pasta_base.rglob("*.zip"):
        subdir = out / zip_path.stem
        subdir.mkdir(parents=True, exist_ok=True)

        try:
            with zipfile.ZipFile(zip_path, "r") as zf:
                for info in zf.infolist():
                    nome = info.filename
                    if nome.endswith("/") or nome.endswith("\\"):
                        continue
                    base_nome = os.path.basename(nome)
                    if base_nome.lower().endswith(".bmp") and "uv" in base_nome.lower():
                        destino = subdir / base_nome
                        # Já extraído numa execução anterior (galeria é
                        # regenerada a cada rodada do pipeline) — pula em vez
                        # de criar cópias "_1", "_2", "_3"... a cada re-run,
                        # o que inflava o disco indefinidamente sem limite.
                        if destino.exists() and destino.stat().st_size > 0:
                            extraidos.append(destino)
                            continue
                        with zf.open(info, "r") as src, open(destino, "wb") as dst:
                            dst.write(src.read())
                        extraidos.append(destino)
        except zipfile.BadZipFile:
            pass
        except Exception:
            pass

    return extraidos, out


# ─── GALERIA HTML ─────────────────────────────────────────────────────────────

@task(name="gerar_galeria_uv")
def gerar_galeria_uv(
    pasta_downloads: Path = DOWNLOADS_DIR,
    pais_filtro: Optional[str] = None,
    abrir_browser: bool = False,
) -> Path:
    """
    Extrai BMPs UV dos ZIPs e gera galeria HTML.
    Se `pais_filtro` for informado, limita aos ZIPs desse país.
    Retorna o caminho do HTML gerado.
    """
    logger = get_run_logger()
    pasta_downloads = Path(pasta_downloads)

    # Mesma tag em todas as linhas desta task: sigla do país quando houver
    # filtro, "GAL" só na varredura global (sem país definido).
    tag = pais_filtro.upper() if pais_filtro else "GAL"

    if pais_filtro:
        pasta_busca = pasta_downloads / pais_filtro.upper()
        if not pasta_busca.exists():
            logger.warning(f"[{tag}] Pasta do país '{pais_filtro}' não encontrada em {pasta_downloads}.")
            pasta_busca = pasta_downloads
    else:
        pasta_busca = pasta_downloads

    arquivos_uv, pasta_uv = _extrair_bmps_uv(pasta_busca)

    if not arquivos_uv:
        logger.warning(f"[{tag}] Nenhuma BMP 'UV' encontrada — galeria vazia.")
        html_path = pasta_uv / "_uv_gallery.html"
        html_path.write_text("<html><body><p>Nenhuma imagem UV encontrada.</p></body></html>", encoding="utf-8")
        return html_path

    arquivos_uv = sorted(arquivos_uv, key=lambda p: (p.parent.name, p.name))
    html_path = pasta_uv / "_uv_gallery.html"

    itens = []
    for img in arquivos_uv:
        uri = img.as_uri()
        caption = f"{img.parent.name}/{img.name}"
        itens.append(f"""
        <a class="card" href="{uri}" target="_blank" rel="noopener">
            <img src="{uri}" alt="{caption}">
            <div class="caption">{caption}</div>
        </a>""")

    html = f"""<!doctype html>
<html lang="pt-BR">
<meta charset="utf-8">
<title>Galeria UV BMP{f' — {pais_filtro}' if pais_filtro else ''}</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
  body {{ margin:0; font-family: system-ui, sans-serif; background:#0f1115; color:#eaeef3; }}
  header {{ padding:16px 20px; position:sticky; top:0; background:#0f1115cc;
           backdrop-filter:blur(6px); border-bottom:1px solid #22262e; }}
  h1 {{ font-size:18px; margin:0 0 4px 0; }}
  .sub {{ font-size:13px; opacity:.8; }}
  main {{ padding:16px; }}
  .grid {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(220px,1fr)); gap:14px; }}
  .card {{ display:block; background:#141821; border:1px solid #1d2330; border-radius:14px;
           overflow:hidden; text-decoration:none; color:inherit;
           transition:transform .08s ease, border-color .2s ease; }}
  .card:hover {{ transform:translateY(-2px); border-color:#2b3244; }}
  .card img {{ display:block; width:100%; height:180px; object-fit:cover; background:#0a0c10; }}
  .caption {{ padding:10px 12px; font-size:12px; white-space:nowrap;
              overflow:hidden; text-overflow:ellipsis; border-top:1px solid #1d2330; }}
  footer {{ padding:10px 16px 24px; font-size:12px; opacity:.7; }}
</style>
<body>
  <header>
    <h1>Galeria de BMPs com "UV"{f' — {pais_filtro}' if pais_filtro else ''}</h1>
    <div class="sub">{len(arquivos_uv)} arquivos &bull; {pasta_uv.as_posix()}</div>
  </header>
  <main><div class="grid">{"".join(itens)}</div></main>
  <footer>Clique na imagem para abrir em outra aba.</footer>
</body>
</html>"""

    html_path.write_text(html, encoding="utf-8")
    logger.info(f"[{tag}] Galeria UV criada: {len(arquivos_uv)} imagem(ns) → {html_path}")

    if abrir_browser:
        webbrowser.open(html_path.as_uri())

    return html_path


# ─── RELATÓRIO CONSOLIDADO FINAL ─────────────────────────────────────────────

# Status possíveis de cada modelo de documento
STATUS_CONFIRMADO           = "CONFIRMADO"           # Modelo conhecido + data encontrada → prossegue
STATUS_MODELO_NOVO          = "MODELO_NOVO"           # Fora das referências, confirmado por PRADO/EdisonTD → treinar
STATUS_AGUARDA_INVESTIGACAO = "AGUARDA_INVESTIGACAO"  # Fora das referências, sem confirmação externa → escanteio por ora
STATUS_SEM_DATA             = "SEM_DATA"              # Sem ano identificado → escanteio

_RE_ZIP = re.compile(r"^([A-Z]{3})_([A-Z0-9]+)_(\d+)_Err_(\d+)_", re.IGNORECASE)


@task(name="gerar_relatorio_consolidado")
def gerar_relatorio_consolidado(
    downloads_dir: Path = DOWNLOADS_DIR,
    db_path: Path = DB_PATH,
    reports_dir: Path = REPORTS_DIR,
    paises_iso_path: Path = PATH_PAISES_ISO,
) -> Path:
    """
    Gera o relatório final consolidado que classifica automaticamente cada
    modelo de documento baixado em uma das quatro categorias:

    ✅ CONFIRMADO          — Modelo conhecido nas referências, data identificada.
                             Pode ser processado normalmente.

    🔍 MODELO_NOVO         — Não está nas referências, mas PRADO ou EdisonTD
                             confirmam que o país emite esse tipo de documento.
                             Precisa ser treinado antes de processar.

    ⏳ AGUARDA_INVESTIGACAO — Não está nas referências e nenhuma fonte externa
                             confirmou o documento. Pode ser erro de captura ou
                             passaporte ainda não catalogado. Vai para escanteio.

    🚫 SEM_DATA             — Sem ano identificado na imagem. Vai para escanteio.

    Saídas:
        reports/relatorio_consolidado.csv  — Para análise / PowerBI
        reports/relatorio_consolidado.json — Para o dashboard
    """
    import csv

    logger = get_run_logger()
    downloads_dir = Path(downloads_dir)
    db_path = Path(db_path)
    reports_dir = Path(reports_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)

    # ── 1. Mapa ISO alpha3 → nome do país ────────────────────────────────
    iso_map: dict = {}
    paises_iso_path = Path(paises_iso_path)
    if paises_iso_path.exists():
        with open(paises_iso_path, encoding="utf-8") as f:
            for entry in json.load(f):
                code = entry.get("alpha-3")
                if code:
                    iso_map[code] = entry.get("nome", code)

    def nome_pais(code: str) -> str:
        return iso_map.get(code.upper(), code.upper())

    # ── 2. Lê o banco — status de cada (country, type, subtype) ──────────
    # Inclui 'active' (confirmado) e 'unusable' (sem data)
    db_status: dict = {}   # (country, type, subtype) → (model/ano, status)
    if db_path.is_file():
        conn = sqlite3.connect(db_path)
        rows = conn.execute(
            "SELECT country, type, subtype, model, status FROM DOCUMENT_ID"
        ).fetchall()
        conn.close()
        for country, typ, sub, model, status in rows:
            key = (country.upper(), typ.upper(), str(sub))
            db_status[key] = (model or "ND", status or "active")
        logger.info("[REL] %d registros carregados do banco.", len(db_status))

    # ── 3. Lê documentos novos (não encontrados nas referências) ─────────
    docs_novos_path = reports_dir / "documentos_novos.json"
    docs_novos_set: set = set()
    if docs_novos_path.exists():
        try:
            for d in json.loads(docs_novos_path.read_text(encoding="utf-8")):
                docs_novos_set.add(
                    (d["country"].upper(), d["type"].upper(), str(d["subtype"]))
                )
        except Exception as exc:
            logger.warning("[REL] Falha ao ler documentos_novos.json: %s", exc)

    # ── 4. Lê resultados PRADO e EdisonTD para confirmar países ──────────
    # Um país "confirmado" por fonte externa significa que ele emite documentos
    # reais — o modelo novo provavelmente é uma versão não treinada, não uma
    # captura defeituosa.
    paises_confirmados_externamente: set = set()

    def _carregar_confirmados(json_path: Path) -> None:
        if json_path.exists():
            try:
                dados = json.loads(json_path.read_text(encoding="utf-8"))
                for alpha3, info in dados.items():
                    if isinstance(info, dict) and info.get("total", 0) > 0:
                        paises_confirmados_externamente.add(alpha3.upper())
            except Exception:
                pass

    _carregar_confirmados(reports_dir / "prado_paises_novos.json")
    _carregar_confirmados(reports_dir / "edison_paises.json")

    # Países já conhecidos no banco também são "confirmados"
    for (country, _, __) in db_status:
        paises_confirmados_externamente.add(country)

    logger.info(
        "[REL] %d países confirmados por fontes externas/banco.",
        len(paises_confirmados_externamente),
    )

    # ── 5. Varre ZIPs baixados — um por modelo (country/type/subtype) ────
    # Agrega ocorrências e códigos de erro por modelo.
    modelos: dict = {}  # (country, type, subtype) → {"ocorrencias": int, "erros": set, "ano": str}

    for zip_path in downloads_dir.rglob("*.zip"):
        m = _RE_ZIP.match(zip_path.stem)
        if not m:
            continue
        country = m.group(1).upper()
        typ     = m.group(2).upper()
        sub     = m.group(3)
        erro    = m.group(4)
        key = (country, typ, sub)

        if key not in modelos:
            modelos[key] = {"ocorrencias": 0, "erros": set()}
        modelos[key]["ocorrencias"] += 1
        modelos[key]["erros"].add(erro)

    if not modelos:
        logger.warning("[REL] Nenhum ZIP encontrado em '%s'. Relatório vazio.", downloads_dir)

    # ── 6. Classifica cada modelo ─────────────────────────────────────────
    linhas = []

    for (country, typ, sub), dados in sorted(modelos.items()):
        key = (country, typ, sub)
        erros_str = "+".join(sorted(dados["erros"]))

        # Ano e status do banco
        ano, status_db = db_status.get(key, ("N/D", None))

        # Classificação
        if status_db == "unusable":
            status      = STATUS_SEM_DATA
            fonte_conf  = "-"

        elif status_db == "active":
            status      = STATUS_CONFIRMADO
            fonte_conf  = "LOCAL"

        elif key in docs_novos_set:
            # Fora das referências — verifica confirmação externa
            if country in paises_confirmados_externamente:
                status      = STATUS_MODELO_NOVO
                # Identifica qual fonte confirmou
                prado_ok  = _fontes_pais(reports_dir / "prado_paises_novos.json",  country)
                edison_ok = _fontes_pais(reports_dir / "edison_paises.json",       country)
                fonte_conf = " + ".join(filter(None, [
                    "PRADO"    if prado_ok  else "",
                    "EdisonTD" if edison_ok else "",
                ])) or "BANCO"
            else:
                status     = STATUS_AGUARDA_INVESTIGACAO
                fonte_conf = "-"

        else:
            # Não está nas referências mas também não foi listado como "novo"
            # (pode acontecer se o DB foi atualizado entre etapas)
            status     = STATUS_AGUARDA_INVESTIGACAO
            fonte_conf = "-"

        linhas.append({
            "PAÍS":              nome_pais(country),
            "CÓD":               country,
            "TIPO":              typ,
            "SUBTIPO":           sub,
            "ANO":               str(ano),
            "ERROS":             erros_str,
            "OCORRÊNCIAS":       dados["ocorrencias"],
            "STATUS":            status,
            "FONTE_CONFIRMAÇÃO": fonte_conf,
        })

    # ── 7. Salva CSV ──────────────────────────────────────────────────────
    csv_path = reports_dir / "relatorio_consolidado.csv"
    campos = ["PAÍS", "CÓD", "TIPO", "SUBTIPO", "ANO", "ERROS", "OCORRÊNCIAS", "STATUS", "FONTE_CONFIRMAÇÃO"]

    with open(csv_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=campos)
        writer.writeheader()
        writer.writerows(linhas)

    # ── 8. Salva JSON (para dashboard) ───────────────────────────────────
    json_path = reports_dir / "relatorio_consolidado.json"
    json_path.write_text(json.dumps(linhas, ensure_ascii=False, indent=2), encoding="utf-8")

    # ── 9. Log resumo ─────────────────────────────────────────────────────
    contagem = defaultdict(int)
    for l in linhas:
        contagem[l["STATUS"]] += 1

    total = len(linhas)
    logger.info("  ┌─ Classificação de documentos ─────────────────────")
    logger.info("  │  Total de modelos únicos analisados : %d", total)
    logger.info("  │  ✅ %-28s : %d", STATUS_CONFIRMADO,           contagem[STATUS_CONFIRMADO])
    logger.info("  │  🔍 %-28s : %d", STATUS_MODELO_NOVO,          contagem[STATUS_MODELO_NOVO])
    logger.info("  │  ⏳ %-28s : %d", STATUS_AGUARDA_INVESTIGACAO, contagem[STATUS_AGUARDA_INVESTIGACAO])
    logger.info("  │  🚫 %-28s : %d", STATUS_SEM_DATA,             contagem[STATUS_SEM_DATA])
    logger.info("  └───────────────────────────────────────────────────")
    logger.info("  Relatório salvo em: %s", csv_path)

    return csv_path


def _fontes_pais(json_path: Path, country: str) -> bool:
    """Retorna True se o país tiver total > 0 no relatório PRADO ou Edison."""
    if not json_path.exists():
        return False
    try:
        dados = json.loads(json_path.read_text(encoding="utf-8"))
        info = dados.get(country.upper(), {})
        return isinstance(info, dict) and info.get("total", 0) > 0
    except Exception:
        return False

