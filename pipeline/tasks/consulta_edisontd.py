"""
Consulta de documentos de viagem no EdisonTD
(Polícia Nacional Holandesa — https://www.edisontd.nl)

Usado como fonte secundária para países NÃO cobertos pelo PRADO
(i.e., países fora da UE / parceiros bilaterais europeus).

Fluxo:
  1. Verifica cache local (JSON). Se país já consultado, retorna do cache.
  2. Usa Playwright para navegar até /country-browser/. O site não exige
     login de verdade — só um aviso/termo de uso com um botão "OK" (ou
     "Accept"/"Agree") pra dispensar antes de liberar o acesso completo.
     `_aceitar_disclaimer` cuida disso. Um formulário de usuário/senha real
     só é tentado (via `_do_login`) no caso raro de a página realmente
     exigir credenciais — hoje isso não acontece na prática.
  3. Encontra o ID numérico do país e navega para
     /document-type-browser/{country_id} pra extrair os documentos.
  4. Salva resultado no cache para execuções futuras.

Pré-requisitos:
  pip install playwright pycountry
  playwright install chromium

  AKP_EDISON_USER / AKP_EDISON_PASS são OPCIONAIS — só usadas no fallback
  raro de login real (ver acima). Não são necessárias pro fluxo normal.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from prefect import get_run_logger, task

from pipeline.config import (
    EDISON_COUNTRY_URL,
    EDISON_DOC_URL,
    EDISON_PASS,
    EDISON_USER,
    PATH_EDISON_CACHE,
)

_log = logging.getLogger(__name__)

EDISON_BASE  = "https://www.edisontd.nl"
EDISON_LOGIN = f"{EDISON_BASE}/account/login/"


# ─── MAPEAMENTO alpha3 → nome em inglês (fallback sem pycountry) ─────────────

def _alpha3_to_name(alpha3: str) -> Optional[str]:
    """Tenta converter alpha3 ISO 3166-1 para nome em inglês do país."""
    try:
        import pycountry
        country = pycountry.countries.get(alpha3=alpha3)
        return country.name if country else None
    except ImportError:
        return None


# ─── CACHE LOCAL ──────────────────────────────────────────────────────────────

def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.is_file():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            _log.warning("[EDISON] Cache corrompido, ignorado: %s", exc)
    return {}


def _save_cache(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


# ─── PLAYWRIGHT ───────────────────────────────────────────────────────────────

def _playwright_disponivel() -> bool:
    try:
        import playwright  # noqa: F401
        return True
    except ImportError:
        return False


def _find_country_doc_url(page, alpha3: str) -> Optional[str]:
    """
    Navega pelo country-browser já carregado e retorna a URL do
    document-type-browser correspondente ao país alpha3.

    Estratégias (em ordem):
      1. Procura alpha3 no texto de links para document-type-browser.
      2. Procura o nome em inglês do país (via pycountry) no texto dos links.
      3. Loga o que encontrou para diagnóstico.
    """
    import re as _re

    links = page.query_selector_all("a[href*='document-type-browser']")
    alpha3_up = alpha3.upper()

    # Estratégia 1 — alpha3 visível no texto do link
    for link in links:
        text = (link.inner_text() or "").strip().upper()
        href = link.get_attribute("href") or ""
        if alpha3_up in text:
            full = f"{EDISON_BASE}{href}" if href.startswith("/") else href
            _log.debug("[EDISON] %s — link encontrado via alpha3: %s", alpha3, full)
            return full

    # Estratégia 2 — nome do país em inglês
    name = _alpha3_to_name(alpha3)
    if name:
        name_up = name.upper()
        for link in links:
            text = (link.inner_text() or "").strip().upper()
            href = link.get_attribute("href") or ""
            if name_up in text:
                full = f"{EDISON_BASE}{href}" if href.startswith("/") else href
                _log.debug("[EDISON] %s — link encontrado via nome '%s': %s", alpha3, name, full)
                return full

    # Diagnóstico: mostra os primeiros textos para ajudar a identificar o padrão
    sample = [
        (link.inner_text() or "").strip()
        for link in links[:5]
    ]
    _log.debug(
        "[EDISON] %s — não encontrado. Exemplos na página: %s",
        alpha3, sample,
    )
    return None


def _aceitar_disclaimer(page, alpha3: str) -> bool:
    """
    O EdisonTD não exige login de verdade pra navegação básica — só mostra
    um aviso/termo de uso (disclaimer) com um botão de confirmação antes de
    liberar o acesso completo. Essa função procura e clica nesse botão.

    Tenta múltiplos textos (PT/EN/NL, já que o site é da polícia holandesa)
    e, se não encontrar nada clicável, assume que não havia disclaimer pra
    dispensar (não é necessariamente um erro — algumas sessões/cookies já
    vêm com o termo aceito).

    Retorna True se clicou em algo ou se não havia nada a dispensar.
    """
    textos_botao = [
        "OK", "Ok", "Accept", "I agree", "I Agree", "Agree",
        "Akkoord", "Doorgaan", "Continue", "Confirm",
    ]
    for texto in textos_botao:
        try:
            botao = page.get_by_role("button", name=texto, exact=False)
            if botao.count() > 0:
                botao.first.click(timeout=3_000)
                page.wait_for_load_state("networkidle", timeout=10_000)
                _log.debug("[EDISON] %s — disclaimer dispensado (botão '%s').", alpha3, texto)
                return True
        except Exception:
            continue
        try:
            link = page.get_by_role("link", name=texto, exact=False)
            if link.count() > 0:
                link.first.click(timeout=3_000)
                page.wait_for_load_state("networkidle", timeout=10_000)
                _log.debug("[EDISON] %s — disclaimer dispensado (link '%s').", alpha3, texto)
                return True
        except Exception:
            continue

    # Nada encontrado pra clicar — provavelmente não havia disclaimer nessa
    # navegação (ex: cookie de sessão anterior já aceitou).
    return True


def _do_login(page, alpha3: str) -> bool:
    """Preenche o formulário de login. Retorna True se bem-sucedido."""
    if not (EDISON_USER and EDISON_PASS):
        _log.warning(
            "[EDISON] %s — site pediu login mas credenciais não configuradas. "
            "Defina AKP_EDISON_USER e AKP_EDISON_PASS.",
            alpha3,
        )
        return False

    _log.info("[EDISON] %s — login necessário, autenticando...", alpha3)
    try:
        from playwright.sync_api import TimeoutError as PWTimeout
        page.fill("input[name='username']", EDISON_USER)
        page.fill("input[name='password']", EDISON_PASS)
        page.click("button[type='submit'], input[type='submit']")
        page.wait_for_load_state("networkidle", timeout=20_000)
    except Exception as exc:
        _log.warning("[EDISON] Falha ao autenticar para '%s': %s", alpha3, exc)
        return False

    if "login" in page.url.lower():
        _log.warning(
            "[EDISON] %s — login falhou. Verifique AKP_EDISON_USER e AKP_EDISON_PASS.",
            alpha3,
        )
        return False
    return True


def _scrape_edison(alpha3: str) -> Optional[List[Dict[str, Any]]]:
    """
    Acessa o EdisonTD e busca documentos de viagem do país informado.

    Fluxo:
      1. Navega para /country-browser/ — dispensa o disclaimer/termo de uso
         (sem login real; só cai no fallback de usuário/senha se sobrar um
         campo de senha na página).
      2. Procura o link do país (pelo alpha3 ou nome em inglês).
      3. Navega para /document-type-browser/{id} e extrai documentos.

    Retorna:
        Lista de dicts com os documentos, [] se país não encontrado,
        None se Playwright indisponível ou site inacessível.
    """
    if not _playwright_disponivel():
        _log.warning(
            "[EDISON] Playwright não instalado. Execute:\n"
            "  pip install playwright\n"
            "  playwright install chromium"
        )
        return None

    from playwright.sync_api import TimeoutError as PWTimeout, sync_playwright
    import re as _re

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
                locale="en-US",
            )
            page = ctx.new_page()

            # ── Passo 1: Navega para country-browser ─────────────────────────
            try:
                page.goto(EDISON_COUNTRY_URL, wait_until="networkidle", timeout=20_000)
            except PWTimeout:
                _log.warning("[EDISON] Timeout ao acessar country-browser.")
                browser.close()
                return None

            # ── Passo 2: dispensa disclaimer/termo de uso, se aparecer ─────────
            # O site normalmente NÃO exige login de verdade — só um aviso com
            # botão de confirmação (ver _aceitar_disclaimer). Só tentamos o
            # fluxo de usuário/senha (_do_login) no caso raro de sobrar um
            # campo de senha na página mesmo depois de dispensar o aviso.
            _aceitar_disclaimer(page, alpha3)

            if page.query_selector("input[type='password']"):
                if not _do_login(page, alpha3):
                    browser.close()
                    return None
                # Volta para country-browser após login
                try:
                    page.goto(EDISON_COUNTRY_URL, wait_until="networkidle", timeout=20_000)
                except PWTimeout:
                    _log.warning("[EDISON] Timeout ao acessar country-browser após login.")
                    browser.close()
                    return None

            # ── Passo 3: Encontra o link do país ─────────────────────────────
            doc_url = _find_country_doc_url(page, alpha3)
            if not doc_url:
                _log.info("[EDISON] %s — país não encontrado no country-browser.", alpha3)
                browser.close()
                return []

            # ── Passo 4: Navega para a página de documentos do país ───────────
            try:
                resp = page.goto(doc_url, wait_until="networkidle", timeout=20_000)
            except PWTimeout:
                _log.warning("[EDISON] Timeout ao carregar documentos de '%s' (%s).", alpha3, doc_url)
                browser.close()
                return None

            if resp and resp.status in (403, 404):
                _log.info("[EDISON] '%s' — página não encontrada (%d).", alpha3, resp.status)
                browser.close()
                return []

            # ── Passo 5: Extrai documentos ────────────────────────────────────
            # Padrão A: tabela com linhas
            linhas = page.query_selector_all("table tbody tr, .document-row, .result-row")
            for linha in linhas:
                try:
                    celulas = linha.query_selector_all("td")
                    texto_linha = (linha.inner_text() or "").strip()
                    if not texto_linha:
                        continue

                    tipo_desc = celulas[0].inner_text().strip() if len(celulas) > 0 else texto_linha
                    ano_raw   = celulas[1].inner_text().strip() if len(celulas) > 1 else ""
                    codigo    = celulas[2].inner_text().strip() if len(celulas) > 2 else ""

                    anos = _re.findall(r"\b(19|20)\d{2}\b", ano_raw or texto_linha)
                    ano_inicio = int(min(anos)) if anos else None
                    ano_fim    = int(max(anos)) if len(anos) > 1 else None

                    documentos.append({
                        "codigo":     codigo or f"{alpha3}-{len(documentos)+1:03d}",
                        "tipo_desc":  tipo_desc,
                        "ano_inicio": ano_inicio,
                        "ano_fim":    ano_fim,
                        "fonte":      "edisontd",
                        "url":        doc_url,
                    })
                except Exception:
                    continue

            # Padrão B: lista de links (fallback)
            if not documentos:
                links = page.query_selector_all("a.document-link, ul.documents a, .doc-list a, li a")
                for link in links:
                    texto = (link.inner_text() or "").strip()
                    href  = link.get_attribute("href") or ""
                    if not texto:
                        continue
                    anos = _re.findall(r"\b(19|20)\d{2}\b", texto)
                    documentos.append({
                        "codigo":     href.split("/")[-1].replace(".html", ""),
                        "tipo_desc":  texto,
                        "ano_inicio": int(min(anos)) if anos else None,
                        "ano_fim":    int(max(anos)) if len(anos) > 1 else None,
                        "fonte":      "edisontd",
                        "url":        f"{EDISON_BASE}{href}" if href.startswith("/") else href,
                    })

            if not documentos:
                _log.debug(
                    "[EDISON] %s — nenhum documento extraído de %s. "
                    "HTML: %s",
                    alpha3, doc_url,
                    page.content()[:500],
                )

            browser.close()

    except Exception as exc:
        _log.error("[EDISON] Erro inesperado ao consultar '%s': %s", alpha3, exc)
        return None

    return documentos


# ─── TASKS PREFECT ────────────────────────────────────────────────────────────

@task(
    name="consultar_pais_edisontd",
    retries=2,
    retry_delay_seconds=15,
)
def consultar_pais_edisontd(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
) -> Dict[str, Any]:
    """
    Consulta documentos de viagem de um país no EdisonTD.

    Usa cache local para evitar requisições repetidas.
    Retorna dict com ``alpha3``, ``documentos``, ``total``, ``fonte``.
    """
    logger = get_run_logger()
    alpha3 = alpha3.upper()
    cache_path = Path(cache_path) if cache_path else PATH_EDISON_CACHE
    cache = _load_cache(cache_path)

    if not forcar_atualizacao and alpha3 in cache:
        entrada = cache[alpha3]
        logger.info(
            "[EDISON] %s — cache (atualizado em %s): %d doc(s).",
            alpha3,
            str(entrada.get("atualizado_em", "?"))[:10],
            len(entrada.get("documentos", [])),
        )
        return entrada

    logger.info("[EDISON] %s — buscando online...", alpha3)
    documentos = _scrape_edison(alpha3)

    if documentos is None:
        logger.warning(
            "[EDISON] %s — falha na consulta (Playwright indisponível, "
            "credenciais ausentes ou site inacessível).",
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
        "fonte":         "edisontd",
    }

    cache[alpha3] = entrada
    _save_cache(cache_path, cache)

    logger.info("[EDISON] %s — %d documento(s) encontrado(s).", alpha3, len(documentos))
    return entrada


@task(name="enriquecer_paises_edisontd")
def enriquecer_paises_edisontd(
    paises: List[str],
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = True,
    forcar_atualizacao: bool = False,
) -> Dict[str, Any]:
    """
    Consulta o EdisonTD para uma lista de países e retorna os resultados.

    Parâmetros
    ----------
    paises:
        Lista de códigos Alpha-3 ICAO a consultar.
    apenas_passaportes:
        Se True, filtra apenas documentos cujo tipo_desc contenha "passport"
        (case-insensitive). Ajuste conforme a nomenclatura real do EdisonTD.
    """
    logger = get_run_logger()

    if not paises:
        logger.info("[EDISON] Nenhum país para consultar.")
        return {}

    logger.info(
        "[EDISON] Iniciando consulta para %d país(es): %s",
        len(paises), ", ".join(paises),
    )

    resultados: Dict[str, Any] = {}
    total = len(paises)

    for i, alpha3 in enumerate(paises, 1):
        resultado = consultar_pais_edisontd(
            alpha3=alpha3,
            cache_path=cache_path,
            forcar_atualizacao=forcar_atualizacao,
        )

        if apenas_passaportes:
            resultado = dict(resultado)
            resultado["documentos"] = [
                d for d in resultado.get("documentos", [])
                if "passport" in (d.get("tipo_desc") or "").lower()
                or "pasaporte" in (d.get("tipo_desc") or "").lower()
                or "passaporte" in (d.get("tipo_desc") or "").lower()
            ]
            resultado["total"] = len(resultado["documentos"])

        resultados[alpha3] = resultado
        logger.info(
            "[EDISON] (%d/%d) %s — %d passaporte(s).",
            i, total, alpha3, resultado["total"],
        )

    com_docs = sum(1 for r in resultados.values() if r["total"] > 0)
    logger.info(
        "[EDISON] Consulta concluída: %d/%d países com passaportes encontrados.",
        com_docs, total,
    )
    return resultados


@task(name="gerar_relatorio_edisontd")
def gerar_relatorio_edisontd(
    resultados: Dict[str, Any],
    output_path: Optional[Path] = None,
) -> None:
    """Salva os resultados da consulta EdisonTD em JSON para auditoria."""
    from pipeline.config import REPORTS_DIR

    logger = get_run_logger()
    out = Path(output_path) if output_path else REPORTS_DIR / "edison_paises.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(resultados, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    logger.info("[EDISON] Relatório salvo em %s", out)
