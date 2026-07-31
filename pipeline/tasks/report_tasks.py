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

# HISTÓRICO DO BUG QUE DEIXAVA ESTE RELATÓRIO ZERADO (corrigido 2026-07-30)
#
# Por anos este relatório saía com "Nenhum ZIP encontrado / Relatório vazio",
# mesmo com 17.594 ZIPs reais na pasta de downloads. Duas causas empilhadas:
#
#   1. Ele varria os ZIPs e tentava extrair (país, tipo, subtipo) do NOME do
#      arquivo com uma regex que exigia subtipo numérico. Os nomes reais são
#      "AUS_ICAO_Ak_Err_12_1782256359027" — o terceiro token é "Ak", não
#      número. Nenhum dos 17.594 casava.
#
#   2. Mais de fundo: mesmo com a regex certa, a chave vinda do nome do ZIP
#      (AUS, ICAO, Ak) nunca bateria com a chave do DOCUMENT_ID (AUS, P, 3).
#      São vocabulários diferentes — o que já estava documentado em
#      `db_tasks.atualizar_anos_por_hash`: "das 104 linhas 'ND' reais no
#      banco, 0 foram resolvidas historicamente por esta função".
#
# A correção NÃO foi ajustar a regex: foi parar de derivar identidade do nome
# do arquivo. O `identificar_documentos_novos_vs_db` já resolve essa ligação
# por HASH PERCEPTUAL da imagem UV e grava as duas identidades juntas em
# `reports/documentos_novos.json`:
#
#     {"country": "AGO", "type": "P", "subtype": "7",
#      "zip_path": "...\\AGO_ICAO_Ak_Err_12_178....zip", "hash": "38f8..."}
#
# Ou seja: a chave do banco e o ZIP de origem, já casados. Este relatório
# agora se monta a partir de (a) todas as linhas do DOCUMENT_ID — o inventário
# do que já é conhecido — e (b) esse JSON, para os modelos novos. O nome do
# ZIP só é usado para o que ele realmente identifica sozinho: o código de erro
# ICAO (`_RE_ERRO`), que é posicional e confiável.
_RE_ERRO = re.compile(r"_Err_(\d+)_", re.IGNORECASE)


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

    # ── 5. Monta o universo de modelos a classificar ──────────────────────
    # Duas fontes, ambas já na MESMA chave do banco (country, type, subtype)
    # — ver comentário sobre o bug histórico no topo do arquivo:
    #
    #   (a) DOCUMENT_ID: tudo que já é conhecido/treinado. É o inventário —
    #       sem ele o relatório só mostraria novidade e nunca o que já está
    #       resolvido, o que dá a falsa impressão de que nada foi feito.
    #   (b) documentos_novos.json: os modelos novos detectados nesta execução,
    #       cada entrada trazendo o ZIP de origem (para o código de erro) e o
    #       hash perceptual que fez a ligação.
    modelos: dict = {}   # (country, type, subtype) → {"ocorrencias": int, "erros": set}

    def _garantir(key: tuple) -> dict:
        if key not in modelos:
            modelos[key] = {"ocorrencias": 0, "erros": set()}
        return modelos[key]

    # (a) Inventário do banco.
    for key in db_status:
        _garantir(key)

    # (b) Modelos novos + ocorrências/códigos de erro vindos do ZIP de origem.
    docs_novos_brutos: list = []
    if docs_novos_path.exists():
        try:
            docs_novos_brutos = json.loads(docs_novos_path.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning("[REL] Falha ao reler documentos_novos.json: %s", exc)

    for d in docs_novos_brutos:
        try:
            key = (str(d["country"]).upper(), str(d["type"]).upper(), str(d["subtype"]))
        except (KeyError, TypeError):
            continue
        entrada = _garantir(key)
        entrada["ocorrencias"] += 1
        zip_nome = Path(str(d.get("zip_path") or "")).name
        m_erro = _RE_ERRO.search(zip_nome)
        if m_erro:
            entrada["erros"].add(m_erro.group(1))

    if not modelos:
        logger.warning(
            "[REL] Nenhum modelo a classificar: DOCUMENT_ID vazio (%s) e "
            "documentos_novos.json sem entradas utilizáveis (%s).",
            db_path, docs_novos_path,
        )
    else:
        logger.info(
            "[REL] %d modelo(s) a classificar (%d do banco + %d novo(s) detectado(s)).",
            len(modelos), len(db_status), len(docs_novos_set),
        )

    # Precomputa a fonte de confirmação externa por país — antes isso era
    # relido do disco dentro do loop de classificação (2 leituras de JSON por
    # linha; com 1700+ linhas virava milhares de I/O sem necessidade).
    paises_prado = _paises_com_documentos(reports_dir / "prado_paises_novos.json")
    paises_edison = _paises_com_documentos(reports_dir / "edison_paises.json")

    # ── 6. Classifica cada modelo ─────────────────────────────────────────
    linhas = []

    for (country, typ, sub), dados in sorted(modelos.items()):
        key = (country, typ, sub)
        erros_str = "+".join(sorted(dados["erros"])) or "-"

        # Ano e status do banco
        ano, status_db = db_status.get(key, ("N/D", None))

        # ── Classificação ─────────────────────────────────────────────────
        # ORDEM IMPORTA (corrigido 2026-07-30). Antes o status do banco era
        # testado primeiro, e como os modelos recém-detectados são inseridos
        # nesta mesma execução SEM ano (logo status='unusable'), todos eles
        # caíam em SEM_DATA — o relatório mostrava "0 MODELO_NOVO" com 1347
        # modelos novos detectados, escondendo justamente a informação que o
        # dev que vai treinar precisa.
        #
        # "É um modelo novo?" tem precedência sobre "tem ano?": um modelo
        # novo sem ano ainda é, antes de tudo, um modelo a treinar — a falta
        # de ano é um detalhe a resolver dentro desse trabalho (e o pipeline
        # já tenta resolver via OCR e busca IA-web), não um motivo pra manda-
        # -lo pro escanteio.
        confirmacao_real = " + ".join(filter(None, [
            "PRADO"    if country in paises_prado  else "",
            "EdisonTD" if country in paises_edison else "",
        ]))

        if key in docs_novos_set:
            # Recém-detectado no bucket, ainda não treinado. A distinção
            # MODELO_NOVO vs AGUARDA_INVESTIGACAO usa APENAS confirmação
            # externa de verdade (PRADO/EdisonTD) — não o conjunto
            # `paises_confirmados_externamente`, que inclui todo país
            # presente no banco e portanto marcaria tudo como confirmado,
            # tornando a coluna decorativa.
            if confirmacao_real:
                status     = STATUS_MODELO_NOVO
                fonte_conf = confirmacao_real
            else:
                status     = STATUS_AGUARDA_INVESTIGACAO
                fonte_conf = "-"

        elif status_db == "unusable" or str(ano).upper() in ("ND", "N/D", ""):
            status     = STATUS_SEM_DATA
            fonte_conf = confirmacao_real or "-"

        elif status_db == "active":
            status     = STATUS_CONFIRMADO
            fonte_conf = confirmacao_real or "LOCAL"

        else:
            status     = STATUS_AGUARDA_INVESTIGACAO
            fonte_conf = confirmacao_real or "-"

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


def _paises_com_documentos(json_path: Path) -> set:
    """
    Lê um relatório de fonte externa (prado_paises_novos.json /
    edison_paises.json) e devolve o conjunto de países com pelo menos 1
    documento encontrado.

    Substitui a antiga `_fontes_pais(json_path, country)`, que era chamada
    dentro do loop de classificação e reabria o JSON a cada linha do
    relatório — com 1700+ modelos isso eram milhares de leituras de disco
    para responder uma pergunta que só precisa ser respondida uma vez.
    """
    if not json_path.exists():
        return set()
    try:
        dados = json.loads(json_path.read_text(encoding="utf-8"))
    except Exception:
        return set()
    return {
        str(alpha3).upper()
        for alpha3, info in dados.items()
        if isinstance(info, dict) and info.get("total", 0) > 0
    }

