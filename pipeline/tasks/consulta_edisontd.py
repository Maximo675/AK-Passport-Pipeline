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
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from prefect import get_run_logger, task
from prefect.cache_policies import NO_CACHE

from pipeline.config import (
    EDISON_ATRASO_DETALHE_S,
    EDISON_BUSCAR_ANO_DETALHE,
    EDISON_CAPTURAR_EVIDENCIA,
    EDISON_COUNTRY_URL,
    EDISON_DOC_URL,
    EDISON_PASS,
    EDISON_USER,
    EVIDENCIAS_DIR,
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
        country = pycountry.countries.get(alpha_3=alpha3)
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
    Lê o <select> de países do country-browser e retorna a URL de
    document-type-browser correspondente ao país alpha3.

    Confirmado navegando o site de verdade (2026-07): o EdisonTD lista os
    países num único <select> (não em links soltos) — cada <option> tem o
    nome do país em inglês como texto visível e o caminho relativo (ex:
    "/document-type-browser/403" para o Brasil) como atributo `value`.

    Casamento por nome via pycountry (alpha3 → nome em inglês), com
    fallback pra correspondência parcial — nomes oficiais às vezes
    divergem entre pycountry e o EdisonTD (ex: "Congo, Democratic
    Republic" no site vs. nome ISO mais formal do pycountry).
    """
    options = page.query_selector_all("select option")

    candidatos: List[tuple] = []
    for opt in options:
        valor = (opt.get_attribute("value") or "").strip()
        texto = (opt.inner_text() or "").strip()
        if valor and texto and texto.lower() not in ("--select--", "select"):
            candidatos.append((texto, valor))

    if not candidatos:
        _log.debug("[EDISON] %s — nenhuma opção de país encontrada no <select>.", alpha3)
        return None

    name = _alpha3_to_name(alpha3)
    if name:
        name_up = name.upper()

        # 1) match exato
        for texto, valor in candidatos:
            if texto.upper() == name_up:
                full = f"{EDISON_BASE}{valor}" if valor.startswith("/") else valor
                _log.debug("[EDISON] %s — país encontrado (match exato '%s'): %s", alpha3, texto, full)
                return full

        # 2) match parcial (nomes oficiais divergem entre pycountry e o site)
        for texto, valor in candidatos:
            if name_up in texto.upper() or texto.upper() in name_up:
                full = f"{EDISON_BASE}{valor}" if valor.startswith("/") else valor
                _log.debug("[EDISON] %s — país encontrado (match parcial '%s'): %s", alpha3, texto, full)
                return full

    _log.debug(
        "[EDISON] %s — não encontrado no <select> (nome tentado: '%s'). Exemplos: %s",
        alpha3, name, [c[0] for c in candidatos[:5]],
    )
    return None


_RE_ANO = __import__("re").compile(r"\b(19|20)\d{2}\b")


def _extrair_detalhe_modelo(page, url_detalhe: str, alpha3: str) -> Optional[Dict[str, Any]]:
    """
    Abre a página de detalhe de um modelo e extrai o campo "Model:" e o ano.

    Estrutura confirmada ao vivo (2026-07-30) em
    https://www.edisontd.nl/document-details/10269 (Angola):

        Country:        Angola
        Document type:  National Passport
        Model:          003 - Model 2025      ← ano vem daqui

    Os rótulos aparecem como texto na barra lateral. Em vez de depender de
    classes CSS (que mudam sem aviso — foi o que quebrou
    `_find_country_doc_url` antes), procuramos pelo RÓTULO e pegamos o texto
    que vem depois dele. Mais estável a mudanças de layout.

    Returns:
        {"modelo": "003 - Model 2025", "ano": 2025} — ou None se não deu para
        extrair. Nunca levanta exceção: uma página de detalhe indisponível não
        deve derrubar a consulta do país inteiro.
    """
    from playwright.sync_api import TimeoutError as PWTimeout

    try:
        page.goto(url_detalhe, wait_until="domcontentloaded", timeout=20_000)
    except PWTimeout:
        _log.debug("[EDISON] %s — timeout na página de detalhe %s.", alpha3, url_detalhe)
        return None
    except Exception as exc:
        _log.debug("[EDISON] %s — erro ao abrir %s: %s", alpha3, url_detalhe, exc)
        return None

    try:
        texto = page.inner_text("body")
    except Exception:
        return None

    # Pega a linha seguinte ao rótulo "Model:" (o valor fica no elemento
    # abaixo, então no innerText aparece na linha de baixo).
    modelo = None
    linhas = [l.strip() for l in texto.splitlines()]
    for i, linha in enumerate(linhas):
        if linha.rstrip(":").strip().lower() == "model":
            # Próxima linha não vazia
            for prox in linhas[i + 1:i + 4]:
                if prox:
                    modelo = prox
                    break
            break

    if not modelo:
        _log.debug("[EDISON] %s — campo 'Model' não encontrado em %s.", alpha3, url_detalhe)
        return None

    m = _RE_ANO.search(modelo)
    ano = int(m.group()) if m else None
    if ano is None:
        _log.debug(
            "[EDISON] %s — 'Model' sem ano reconhecível (%r) em %s.",
            alpha3, modelo, url_detalhe,
        )

    # ── Print da página como evidência ────────────────────────────────────
    # Requisito trazido pela Polícia Federal (2026-07-30): o card precisa
    # comprovar que a informação é real e verificável, não afirmação da
    # automação. A captura fica no disco e é anexada ao card junto com a URL
    # da fonte — assim quem audita vê o que a automação viu, no momento em
    # que viu, sem depender do site continuar igual (ou acessível).
    caminho_print = None
    if EDISON_CAPTURAR_EVIDENCIA:
        try:
            EVIDENCIAS_DIR.mkdir(parents=True, exist_ok=True)
            model_id = url_detalhe.rstrip("/").split("/")[-1]
            destino = EVIDENCIAS_DIR / f"{alpha3}_edisontd_{model_id}.png"
            page.screenshot(path=str(destino), full_page=True)
            caminho_print = str(destino)
        except Exception as exc:
            _log.debug("[EDISON] %s — falha ao capturar print: %s", alpha3, exc)

    return {
        "modelo": modelo,
        "ano": ano,
        "url_fonte": url_detalhe,
        "print": caminho_print,
        "capturado_em": datetime.now(timezone.utc).isoformat(),
    }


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


def _scrape_edison(alpha3: str, page=None) -> Optional[List[Dict[str, Any]]]:
    """
    Acessa o EdisonTD e busca documentos de viagem do país informado.

    Fluxo:
      1. Navega para /country-browser/ — dispensa o disclaimer/termo de uso
         (sem login real; só cai no fallback de usuário/senha se sobrar um
         campo de senha na página).
      2. Lê o <select> de países e acha a URL de document-type-browser do
         país (pelo nome em inglês via pycountry).
      3. Navega direto pra essa URL e extrai os modelos (links
         /model-browser/{id}, agrupados por heading — tipo de documento).

    Args:
        alpha3: Sigla Alpha-3 do país.
        page:   Página do Playwright já aberta, opcional. Quando fornecida
                (chamada em lote — ver `enriquecer_paises_edisontd`),
                reaproveita o mesmo navegador/contexto entre vários países,
                em vez de abrir um novo (e refazer o disclaimer) a cada
                chamada. None = abre e fecha navegador próprio, como antes.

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
    _dono_do_navegador = page is None
    _pw = None
    _browser = None

    try:
        if _dono_do_navegador:
            _pw = sync_playwright().start()
            _browser = _pw.chromium.launch(headless=True)
            ctx = _browser.new_context(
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
            return None

        # ── Passo 2: dispensa disclaimer/termo de uso, se aparecer ─────────
        # O site normalmente NÃO exige login de verdade — só um aviso com
        # botão de confirmação (ver _aceitar_disclaimer). Só tentamos o
        # fluxo de usuário/senha (_do_login) no caso raro de sobrar um
        # campo de senha na página mesmo depois de dispensar o aviso.
        _aceitar_disclaimer(page, alpha3)

        if page.query_selector("input[type='password']"):
            if not _do_login(page, alpha3):
                return None
            # Volta para country-browser após login
            try:
                page.goto(EDISON_COUNTRY_URL, wait_until="networkidle", timeout=20_000)
            except PWTimeout:
                _log.warning("[EDISON] Timeout ao acessar country-browser após login.")
                return None

        # ── Passo 3: Encontra o link do país ─────────────────────────────
        doc_url = _find_country_doc_url(page, alpha3)
        if not doc_url:
            _log.info("[EDISON] %s — país não encontrado no country-browser.", alpha3)
            return []

        # ── Passo 4: Navega para a página de documentos do país ───────────
        try:
            resp = page.goto(doc_url, wait_until="networkidle", timeout=20_000)
        except PWTimeout:
            _log.warning("[EDISON] Timeout ao carregar documentos de '%s' (%s).", alpha3, doc_url)
            return None

        if resp and resp.status in (403, 404):
            _log.info("[EDISON] '%s' — página não encontrada (%d).", alpha3, resp.status)
            return []

        # ── Passo 5: Extrai documentos ────────────────────────────────────
        # Confirmado navegando o site de verdade (2026-07): não é uma
        # tabela, é uma lista de <a href="/model-browser/{id}"> agrupados
        # sob headings (<h*>) como "National Passport:", "Diplomatic
        # Passport:", "Official Passport:" etc. Percorre o DOM em ordem
        # (via page.evaluate — mais confiável que tentar recriar isso com
        # query_selector, já que precisamos saber qual heading veio antes
        # de cada link) pra associar cada modelo ao heading mais recente.
        brutos = page.evaluate(
            """
            () => {
                const main = document.querySelector('main');
                if (!main) return [];
                const out = [];
                let heading = null;
                const walk = (node) => {
                    for (const el of node.children) {
                        if (/^H[1-6]$/.test(el.tagName)) {
                            heading = el.textContent.trim().replace(/:\\s*$/, '');
                        } else if (
                            el.tagName === 'A'
                            && el.getAttribute('href')
                            && el.getAttribute('href').includes('/model-browser/')
                        ) {
                            out.push({
                                heading: heading,
                                texto: el.textContent.trim(),
                                href: el.getAttribute('href'),
                            });
                        } else {
                            walk(el);
                        }
                    }
                };
                walk(main);
                return out;
            }
            """
        )

        for item in brutos:
            texto = (item.get("texto") or "").strip()
            href = (item.get("href") or "").strip()
            heading = (item.get("heading") or "").strip()
            if not href:
                continue

            model_id = href.rstrip("/").split("/")[-1]

            documentos.append({
                "codigo":     f"{alpha3}-{model_id}",
                "tipo_desc":  f"{heading} — {texto}".strip(" —"),
                "modelo":     None,   # preenchido no Passo 6 (página de detalhe)
                "ano_inicio": None,
                "ano_fim":    None,
                "fonte":      "edisontd",
                "url":        f"{EDISON_BASE}{href}" if href.startswith("/") else href,
                "url_detalhe": f"{EDISON_BASE}/document-details/{model_id}",
            })

        if not documentos:
            _log.debug("[EDISON] %s — nenhum documento extraído de %s.", alpha3, doc_url)

        # ── Passo 6: ano de cada modelo, na página de detalhe ─────────────
        # DESCOBERTA 2026-07-30: a listagem NÃO tem o ano. Os links
        # `/model-browser/{id}` envolvem a miniatura da imagem, então o texto
        # do link vem vazio — por isso os 335 documentos do relatório saíam
        # todos com `ano_inicio: null`, e todos os cards do Jira com "(ND)".
        # A regex de ano rodava sobre uma string que nunca teve ano.
        #
        # Confirmado ao vivo: o ano está na página individual, no campo
        # "Model:" (ex: "003 - Model 2025"), junto com "Country:" e
        # "Document type:". A URL canônica é /document-details/{id}
        # (/model-browser/{id} redireciona pra ela).
        #
        # Custo: 1 requisição extra por documento. Controlado por
        # EDISON_BUSCAR_ANO_DETALHE (desligável) e por um atraso curto entre
        # páginas, no mesmo espírito do resto do módulo.
        if EDISON_BUSCAR_ANO_DETALHE and documentos:
            _log.info(
                "[EDISON] %s — buscando ano em %d página(s) de detalhe...",
                alpha3, len(documentos),
            )
            for doc in documentos:
                info = _extrair_detalhe_modelo(page, doc["url_detalhe"], alpha3)
                if not info:
                    continue
                doc["modelo"] = info.get("modelo")
                doc["ano_inicio"] = info.get("ano")
                # Trilha de evidência para auditoria no card do Jira.
                doc["url_fonte"] = info.get("url_fonte")
                doc["print_evidencia"] = info.get("print")
                doc["verificado_em"] = info.get("capturado_em")
                # `tipo_desc` da listagem é só a categoria ("National
                # Passport"). Com o campo Model o rótulo fica utilizável.
                if info.get("modelo"):
                    doc["tipo_desc"] = f"{doc['tipo_desc']} — {info['modelo']}".strip(" —")
                if EDISON_ATRASO_DETALHE_S > 0:
                    time.sleep(EDISON_ATRASO_DETALHE_S + random.uniform(0, 0.4))

            com_ano = sum(1 for d in documentos if d.get("ano_inicio"))
            _log.info(
                "[EDISON] %s — ano obtido em %d/%d documento(s).",
                alpha3, com_ano, len(documentos),
            )

    except Exception as exc:
        _log.error("[EDISON] Erro inesperado ao consultar '%s': %s", alpha3, exc)
        return None
    finally:
        if _dono_do_navegador:
            if _browser is not None:
                _browser.close()
            if _pw is not None:
                _pw.stop()

    return documentos


# ─── TASKS PREFECT ────────────────────────────────────────────────────────────

@task(
    name="consultar_pais_edisontd",
    retries=2,
    retry_delay_seconds=15,
    # Mesmo motivo do consultar_pais_prado (ver consulta_documentos.py):
    # `page` (Playwright Page, modo em lote) não é serializável, e sem
    # NO_CACHE o Prefect solta um traceback grande (inofensivo, mas ruidoso)
    # a cada país tentando computar uma chave de cache com esse parâmetro.
    cache_policy=NO_CACHE,
)
def consultar_pais_edisontd(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
    page=None,
) -> Dict[str, Any]:
    """
    Consulta documentos de viagem de um país no EdisonTD.

    Usa cache local para evitar requisições repetidas.

    Args:
        page: Página do Playwright já aberta, opcional — repassada pra
              `_scrape_edison` pra reaproveitar um navegador compartilhado
              entre vários países (ver `enriquecer_paises_edisontd`).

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
    documentos = _scrape_edison(alpha3, page=page)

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
    atraso_entre_paises_s: float = 2.0,
) -> Dict[str, Any]:
    """
    Consulta o EdisonTD para uma lista de países e retorna os resultados.

    Reaproveita UM ÚNICO navegador/contexto Playwright pra todo o lote, em
    vez de abrir um novo por país (ver `_scrape_edison`). Com um navegador
    por país, o disclaimer do EdisonTD precisaria ser dispensado N vezes
    seguidas vindas do mesmo IP — com o contexto compartilhado, isso só
    acontece uma vez por lote. Um pequeno atraso (`atraso_entre_paises_s`)
    entre consultas reais (não entre hits de cache) reduz ainda mais esse
    padrão de requisições em rajada.

    Parâmetros
    ----------
    paises:
        Lista de códigos Alpha-3 ICAO a consultar.
    apenas_passaportes:
        Se True, filtra apenas documentos cujo tipo_desc contenha "passport"
        (case-insensitive). Ajuste conforme a nomenclatura real do EdisonTD.
    forcar_atualizacao:
        Se True, ignora cache pra todos os países do lote.
    atraso_entre_paises_s:
        Pausa entre países que exigem consulta online de verdade. 0 desativa.
    """
    logger = get_run_logger()

    if not paises:
        logger.info("[EDISON] Nenhum país para consultar.")
        return {}

    logger.info(
        "[EDISON] Iniciando consulta para %d país(es): %s",
        len(paises), ", ".join(paises),
    )

    cp = Path(cache_path) if cache_path else PATH_EDISON_CACHE
    cache_atual = _load_cache(cp)

    def _precisa_rede(a: str) -> bool:
        return forcar_atualizacao or a.upper() not in cache_atual

    resultados: Dict[str, Any] = {}
    total = len(paises)

    # Só abre navegador se ao menos um país do lote realmente precisar de
    # consulta online.
    algum_precisa_rede = any(_precisa_rede(a) for a in paises)
    pw = None
    browser = None
    ctx = None

    if algum_precisa_rede and _playwright_disponivel():
        from playwright.sync_api import sync_playwright

        pw = sync_playwright().start()
        browser = pw.chromium.launch(headless=True)
        ctx = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            locale="en-US",
        )

    try:
        for i, alpha3 in enumerate(paises, 1):
            precisa_rede = _precisa_rede(alpha3)
            page = ctx.new_page() if (ctx is not None and precisa_rede) else None
            try:
                resultado = consultar_pais_edisontd(
                    alpha3=alpha3,
                    cache_path=cache_path,
                    forcar_atualizacao=forcar_atualizacao,
                    page=page,
                )
            finally:
                if page is not None:
                    page.close()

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

            if precisa_rede and i < total and atraso_entre_paises_s > 0:
                time.sleep(atraso_entre_paises_s + random.uniform(0, 1.0))
    finally:
        if browser is not None:
            browser.close()
        if pw is not None:
            pw.stop()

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
