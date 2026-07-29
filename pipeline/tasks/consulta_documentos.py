"""
Consulta de documentos de viagem no PRADO
(Public Register of Authentic travel and identity Documents Online)
Conselho da União Europeia — https://www.consilium.europa.eu/prado/en/

Fluxo:
  1. Verifica cache local (JSON).  Se país já foi consultado, retorna do cache.
  2. Usa Playwright (headless Chromium) para contornar a proteção JS do PRADO.
  3. Salva resultado no cache para uso offline e execuções futuras.

Pré-requisito (uma vez por máquina):
  pip install playwright
  playwright install chromium

Codes de tipo de documento no PRADO:
  AO = Passaporte ordinário
  AE = Passaporte de emergência
  AI = Carteira de identidade
  AV = Visto
  AR = Autorização de residência
  AT = Título de viagem (refugiados / apátridas)
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from prefect import get_run_logger, task

from pipeline.config import PATH_PRADO_CACHE

_log = logging.getLogger(__name__)

PRADO_BASE = "https://www.consilium.europa.eu/prado/en"

# Mapeamento de códigos de tipo de documento PRADO → descrição em PT-BR
PRADO_TIPO_MAP: Dict[str, str] = {
    "AO": "Passaporte Ordinário",
    "AE": "Passaporte de Emergência",
    "AI": "Carteira de Identidade",
    "AV": "Visto",
    "AR": "Autorização de Residência",
    "AT": "Título de Viagem",
    "AS": "Documento Especial",
    "AC": "Cartão Consular",
    "AF": "Passaporte para Funcionários",
    "AD": "Passaporte Diplomático",
    "AP": "Passaporte de Serviço",
}

# Regex para extrair ano de vigência da descrição do documento
_RE_ANO = re.compile(r"\b(19|20)\d{2}\b")


# ─── CACHE LOCAL ──────────────────────────────────────────────────────────────

def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.is_file():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            _log.warning("[PRADO] Cache corrompido, ignorado: %s", exc)
    return {}


def _save_cache(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


# ─── PLAYWRIGHT — SCRAPER ─────────────────────────────────────────────────────

def _playwright_disponivel() -> bool:
    try:
        import playwright  # noqa: F401
        return True
    except ImportError:
        return False


def _scrape_prado(alpha3: str) -> Optional[List[Dict[str, Any]]]:
    """
    Usa Playwright para extrair a lista de documentos de um país no PRADO.

    Retorna:
        Lista de dicts com dados do documento, ou None se Playwright não
        estiver instalado, ou lista vazia se o país não existir no PRADO.
    """
    if not _playwright_disponivel():
        _log.warning(
            "[PRADO] Playwright não instalado. Para habilitar a consulta automática execute:\n"
            "  pip install playwright\n"
            "  playwright install chromium"
        )
        return None

    from playwright.sync_api import TimeoutError as PWTimeout, sync_playwright

    documentos: List[Dict[str, Any]] = []

    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True)
            ctx = browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                ),
                locale="pt-BR",
            )
            page = ctx.new_page()

            # ── Passo 1: home do PRADO (passa o bot-check JS do Cloudflare) ──
            try:
                page.goto(
                    f"{PRADO_BASE}/prado-start-page.html",
                    wait_until="networkidle",
                    timeout=8_000,
                )
            except PWTimeout:
                _log.warning("[PRADO] Timeout na home. Tentando continuar...")

            # ── Passo 2: página de listagem de documentos do país ────────────
            # Confirmado navegando o site de verdade (2026-07): a URL correta
            # tem o segmento "prado-documents/" no meio e termina em
            # "all/docs-all.html" (lista todos os documentos do país, de
            # todas as categorias, numa página só). A URL antiga
            # ("{PRADO_BASE}/{alpha3}/index.html") não existe — resultava em
            # página de erro do navegador, então _scrape_prado sempre
            # retornava None/vazio, mesmo com Playwright funcionando.
            country_url = f"{PRADO_BASE}/prado-documents/{alpha3}/all/docs-all.html"
            try:
                resp = page.goto(country_url, wait_until="networkidle", timeout=8_000)
            except PWTimeout:
                _log.warning("[PRADO] Timeout ao carregar país '%s'.", alpha3)
                browser.close()
                return None

            if resp and resp.status == 404:
                _log.info("[PRADO] País '%s' não encontrado no PRADO (404).", alpha3)
                browser.close()
                return []

            # ── Passo 3: extrai links de documentos ──────────────────────────
            # PRADO lista os documentos como links <a href="COM-AO-01001.html">
            # Tenta múltiplos seletores para robustez contra mudanças de layout.
            seletores = [
                f"a[href*='{alpha3}-']",
                "table.toc a",
                ".prado-document-list a",
                "ul.document-list a",
                "a[href$='.html']:not([href*='index'])",
            ]

            links_encontrados = []
            for sel in seletores:
                candidatos = page.query_selector_all(sel)
                if candidatos:
                    links_encontrados = candidatos
                    break

            for link in links_encontrados:
                href = (link.get_attribute("href") or "").strip()
                texto = (link.inner_text() or "").strip()

                # Garante que é um documento do próprio país (ex: COM-AO-01001.html)
                codigo_match = re.search(
                    rf"({re.escape(alpha3)}-[A-Z]{{2}}-\d+)", href, re.IGNORECASE
                )
                if not codigo_match:
                    continue

                codigo = codigo_match.group(1).upper()
                tipo_code = codigo.split("-")[1] if len(codigo.split("-")) >= 2 else "??"
                tipo_desc = PRADO_TIPO_MAP.get(tipo_code, f"Tipo {tipo_code}")

                # LIMITAÇÃO CONHECIDA (2026-07): no layout atual do PRADO, o
                # texto do link é só "{codigo} - {DESCRIÇÃO}" (ex: "BRA-AO-06001
                # - PASSAPORTE"), sem ano — a data ("First Issued On: ...")
                # fica em outro elemento da página, fora do link. Por isso
                # ano_inicio/ano_fim ficam None na prática. Dá pra melhorar
                # isso depois lendo o texto ao redor do link via
                # page.evaluate (igual foi feito em consulta_edisontd.py),
                # mas não foi necessário pro objetivo atual (saber se o
                # documento existe e seu código).
                anos = _RE_ANO.findall(texto)
                ano_inicio = int(min(anos)) if anos else None
                ano_fim    = int(max(anos)) if len(anos) > 1 else None

                # Confirmado navegando o site de verdade (2026-07): a página
                # de detalhe do documento fica em /prado/en/{codigo}/index.html
                # (não "/prado/en/{alpha3}/{codigo}.html", que não existe).
                url_doc = (
                    f"https://www.consilium.europa.eu/prado/en/{codigo}/index.html"
                )

                documentos.append({
                    "codigo":       codigo,
                    "tipo_code":    tipo_code,
                    "tipo_desc":    tipo_desc,
                    "descricao":    texto,
                    "ano_inicio":   ano_inicio,
                    "ano_fim":      ano_fim,
                    "url":          url_doc,
                })

            browser.close()

    except Exception as exc:
        _log.error("[PRADO] Erro inesperado ao consultar '%s': %s", alpha3, exc)
        return None

    return documentos


# ─── TASKS PREFECT ────────────────────────────────────────────────────────────

@task(name="consultar_pais_prado", retries=2, retry_delay_seconds=20)
def consultar_pais_prado(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
) -> Dict[str, Any]:
    """
    Consulta o PRADO para um país e retorna seus documentos conhecidos.
    Armazena resultado em cache local JSON.

    Args:
        alpha3:             Sigla Alpha-3 do país (ex: "COM" para Comores).
        cache_path:         Caminho do JSON de cache. None = usa PATH_PRADO_CACHE.
        forcar_atualizacao: Se True, ignora cache e refaz a consulta web.

    Returns:
        Dict com keys: alpha3, documentos, total, atualizado_em, fonte.
    """
    logger = get_run_logger()
    cache_path = Path(cache_path) if cache_path else PATH_PRADO_CACHE
    alpha3 = alpha3.upper().strip()

    cache = _load_cache(cache_path)

    if not forcar_atualizacao and alpha3 in cache:
        entrada = cache[alpha3]
        logger.info(
            "[PRADO] %s — cache (atualizado em %s): %d doc(s).",
            alpha3,
            str(entrada.get("atualizado_em", "?"))[:10],
            len(entrada.get("documentos", [])),
        )
        return entrada

    logger.info("[PRADO] %s — buscando online...", alpha3)
    documentos = _scrape_prado(alpha3)

    if documentos is None:
        logger.warning(
            "[PRADO] %s — falha na consulta web (Playwright indisponível ou PRADO inacessível).",
            alpha3,
        )
        return cache.get(
            alpha3,
            {"alpha3": alpha3, "documentos": [], "total": 0, "fonte": "nenhuma"},
        )

    entrada: Dict[str, Any] = {
        "alpha3":        alpha3,
        "documentos":    documentos,
        "total":         len(documentos),
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
        "fonte":         "prado",
    }

    cache[alpha3] = entrada
    _save_cache(cache_path, cache)

    logger.info("[PRADO] %s — %d documento(s) encontrado(s).", alpha3, len(documentos))
    return entrada


@task(name="enriquecer_paises_novos")
def enriquecer_paises_novos(
    paises_novos: List[str],
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = True,
) -> Dict[str, Any]:
    """
    Para cada país novo detectado no bucket, consulta o PRADO e retorna
    um resumo estruturado dos modelos de documentos conhecidos.

    Args:
        paises_novos:       Lista de siglas Alpha-3 (ex: ["COM", "SSD"]).
        cache_path:         Caminho do JSON de cache.
        apenas_passaportes: Se True, filtra apenas documentos tipo AO/AE
                            (passaportes ordinários e de emergência).

    Returns:
        Dict alpha3 → resultado do PRADO.
    """
    logger = get_run_logger()

    if not paises_novos:
        logger.info("[PRADO] Nenhum país para consultar.")
        return {}

    logger.info(
        "[PRADO] Iniciando consulta para %d país(es): %s",
        len(paises_novos), ", ".join(paises_novos),
    )
    resultados: Dict[str, Any] = {}
    total = len(paises_novos)

    for i, alpha3 in enumerate(paises_novos, 1):
        resultado = consultar_pais_prado(alpha3=alpha3, cache_path=cache_path)

        if apenas_passaportes:
            resultado = dict(resultado)
            resultado["documentos"] = [
                d for d in resultado.get("documentos", [])
                if d.get("tipo_code") in {"AO", "AE", "AF", "AD", "AP"}
            ]
            resultado["total"] = len(resultado["documentos"])

        resultados[alpha3] = resultado
        logger.info(
            "[PRADO] (%d/%d) %s — %d passaporte(s).",
            i, total, alpha3, resultado["total"],
        )

    com_docs = sum(1 for r in resultados.values() if r["total"] > 0)
    logger.info(
        "[PRADO] Consulta concluída: %d/%d países com passaportes encontrados.",
        com_docs, total,
    )
    return resultados


@task(name="listar_documentos_cache")
def listar_documentos_cache(
    alpha3: str,
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = False,
) -> List[Dict[str, Any]]:
    """
    Retorna os documentos PRADO de um país a partir do cache local,
    sem fazer nenhuma requisição web.
    """
    cache_path = Path(cache_path) if cache_path else PATH_PRADO_CACHE
    cache = _load_cache(cache_path)
    docs = cache.get(alpha3.upper(), {}).get("documentos", [])
    if apenas_passaportes:
        docs = [d for d in docs if d.get("tipo_code") in {"AO", "AE", "AF", "AD", "AP"}]
    return docs


@task(name="gerar_relatorio_prado")
def gerar_relatorio_prado(
    resultados: Dict[str, Any],
    output_path: Optional[Path] = None,
) -> Path:
    """
    Salva um relatório JSON com os modelos PRADO encontrados para os países novos.
    """
    from pipeline.config import REPORTS_DIR

    logger = get_run_logger()
    output_path = (
        Path(output_path) if output_path
        else REPORTS_DIR / "prado_paises_novos.json"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(resultados, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    logger.info("[PRADO] Relatório salvo em: %s", output_path)
    return output_path
