"""
Smoke tests — verificam se PRADO e EdisonTD (fontes externas via Playwright)
ainda estão acessíveis e se os seletores do scraper ainda batem com o HTML
real dos sites.

Por quê existir: em produção (Docker) o Playwright é deixado de fora de
propósito (ver Dockerfile — imagem mais leve). PRADO/EdisonTD só rodam de
verdade quando alguém executa o pipeline localmente/dev; em produção o
pipeline cai silenciosamente pro cache ou pro fallback IA-web. Isso é uma
escolha consciente, mas tem um efeito colateral: se um dos sites mudar o
HTML e todos os seletores pararem de bater, ninguém percebe — o pipeline
continua rodando, só com dados piores. Esses testes servem de alarme cedo
especificamente pra esse cenário (não são testes de unidade do código, são
testes de saúde de uma dependência externa).

Como rodar localmente:
    pip install pytest playwright
    playwright install chromium
    pytest tests/test_prado_edisontd_smoke.py -v

Como rodar só os mais rápidos (sem tocar os sites externos), ou pular os
externos numa suíte maior no futuro:
    pytest -m "not external"

País-canário: Brasil (BRA). Escolhido por ter presença estável e conhecida
no PRADO — se o BRA parar de aparecer lá, é sinal forte de quebra real, não
coincidência de um país obscuro sem dados. Para o EdisonTD (fonte
secundária, focada em países fora do PRADO) não assumimos que o BRA tenha
documentos lá — só que o scraper consegue navegar e responder algo.
"""
from __future__ import annotations

import os

import pytest

pytest.importorskip(
    "playwright",
    reason="Playwright não instalado — pip install playwright && playwright install chromium",
)

from pipeline.tasks.consulta_documentos import PRADO_BASE, _scrape_prado
from pipeline.tasks.consulta_edisontd import EDISON_COUNTRY_URL, _scrape_edison

pytestmark = pytest.mark.external

CANARIO = "BRA"

_EDISON_CREDS_OK = bool(os.environ.get("AKP_EDISON_USER")) and bool(
    os.environ.get("AKP_EDISON_PASS")
)


# ─── PRADO ────────────────────────────────────────────────────────────────────

def test_prado_home_acessivel():
    """Só confirma que o site responde — não passa pelo nosso scraper."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page()
        try:
            resp = page.goto(f"{PRADO_BASE}/prado-start-page.html", timeout=15_000)
            assert resp is not None, "PRADO não respondeu (timeout ou DNS)."
            assert resp.status < 500, f"PRADO respondeu com erro de servidor: {resp.status}"
        finally:
            browser.close()


def test_prado_scraper_encontra_documentos_do_canario():
    """
    Exercita o scraper real (_scrape_prado). Se vier None ou vazio, é sinal
    de que o PRADO está fora do ar OU de que os 5 seletores em
    consulta_documentos.py pararam de bater com o HTML atual do site.
    """
    documentos = _scrape_prado(CANARIO)

    assert documentos is not None, (
        "_scrape_prado retornou None — Playwright indisponível ou timeout "
        "ao acessar o PRADO (ver logs acima)."
    )
    assert len(documentos) > 0, (
        f"PRADO respondeu, mas nenhum documento foi extraído para '{CANARIO}' — "
        "os seletores em consulta_documentos.py provavelmente não batem mais "
        "com o HTML atual do site (mudança de layout)."
    )

    doc = documentos[0]
    assert doc.get("codigo"), "Documento extraído sem campo 'codigo'."
    assert doc.get("url", "").startswith("https://www.consilium.europa.eu"), (
        "URL do documento fora do domínio esperado — parsing pode estar errado."
    )


# ─── EDISONTD ─────────────────────────────────────────────────────────────────

def test_edisontd_country_browser_acessivel():
    """Só confirma que o site responde — não depende de login."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page()
        try:
            resp = page.goto(EDISON_COUNTRY_URL, timeout=20_000)
            assert resp is not None, "EdisonTD não respondeu (timeout ou DNS)."
            assert resp.status < 500, f"EdisonTD respondeu com erro de servidor: {resp.status}"
        finally:
            browser.close()


@pytest.mark.skipif(
    not _EDISON_CREDS_OK,
    reason="AKP_EDISON_USER/AKP_EDISON_PASS não configurados — teste de login pulado.",
)
def test_edisontd_scraper_navega_e_responde():
    """
    Exercita o scraper real (_scrape_edison), incluindo login. Só roda se
    as credenciais estiverem no ambiente. Não afirma que o BRA tem
    documentos ali (EdisonTD é fonte secundária, focada em países fora do
    PRADO) — só que o fluxo de login + navegação + extração roda sem
    quebrar e devolve uma lista (mesmo que vazia), nunca None.
    """
    documentos = _scrape_edison(CANARIO)
    assert documentos is not None, (
        "_scrape_edison retornou None — Playwright indisponível, login "
        "falhou, ou site inacessível (ver logs acima)."
    )
