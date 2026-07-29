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
tanto no PRADO quanto no EdisonTD (confirmado navegando os dois sites ao
vivo em 2026-07) — se o BRA parar de aparecer em qualquer um dos dois, é
sinal forte de quebra real, não coincidência de um país obscuro sem dados.

Nem PRADO nem EdisonTD exigem login de verdade pra esse fluxo — o EdisonTD
só tem um disclaimer/termo de uso com botão de confirmação (dispensado
automaticamente por `_aceitar_disclaimer`), sem usuário/senha. Por isso os
testes abaixo não dependem de nenhuma credencial configurada.
"""
from __future__ import annotations

import pytest

pytest.importorskip(
    "playwright",
    reason="Playwright não instalado — pip install playwright && playwright install chromium",
)

from pipeline.tasks.consulta_documentos import PRADO_BASE, _scrape_prado
from pipeline.tasks.consulta_edisontd import EDISON_COUNTRY_URL, _scrape_edison

pytestmark = pytest.mark.external

CANARIO = "BRA"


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


@pytest.mark.xfail(
    reason=(
        "Bot-check do PRADO (GSC Managed Website) bloqueia consistentemente "
        "navegação automatizada — confirmado ao vivo (2026-07) que NENHUMA "
        "combinação testada resolve o desafio: Chromium headless, Chromium "
        "com janela visível + stealth patches, nem Chrome real (channel="
        "'chrome') com janela visível. Só passa num Chrome comum controlado "
        "manualmente/por extensão (não Playwright). Provavelmente detecção "
        "do próprio CDP (Chrome DevTools Protocol) que o Playwright usa por "
        "baixo dos panos, não só headless ou build do navegador. Mantido "
        "como xfail (não strict) em vez de removido: se um dia passar a "
        "passar, o pytest avisa (XPASS) e vale investigar o que mudou. Isso "
        "NÃO é um problema de produção — o pipeline já cai pro cache/"
        "fallback IA-web quando o PRADO não responde (ver "
        "consultar_pais_prado), e o Playwright é deliberadamente removido da "
        "imagem Docker de produção."
    ),
    strict=False,
)
def test_prado_scraper_encontra_documentos_do_canario():
    """
    Exercita o scraper real (_scrape_prado). Se vier None ou vazio, é sinal
    de que o PRADO está fora do ar OU de que os 5 seletores em
    consulta_documentos.py pararam de bater com o HTML atual do site — OU
    (cenário mais provável hoje, ver xfail acima) do bot-check do PRADO
    bloqueando a navegação automatizada.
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


def test_edisontd_scraper_navega_e_responde():
    """
    Exercita o scraper real (_scrape_edison): dispensa o disclaimer,
    escolhe o país no <select> e extrai a lista de modelos agrupados por
    heading (National Passport, Diplomatic Passport etc.).

    O Brasil tem presença confirmada no EdisonTD (verificado manualmente em
    2026-07 — dezenas de modelos cadastrados), então, diferente do teste
    inicial mais cauteloso, afirmamos len() > 0 aqui também. Não depende de
    nenhuma credencial configurada.
    """
    documentos = _scrape_edison(CANARIO)
    assert documentos is not None, (
        "_scrape_edison retornou None — Playwright indisponível, disclaimer "
        "não dispensado, ou site inacessível (ver logs acima)."
    )
    assert len(documentos) > 0, (
        f"EdisonTD respondeu, mas nenhum documento foi extraído para "
        f"'{CANARIO}' — o país tem presença conhecida no site, então isso "
        "indica que o <select> de países ou a extração de /model-browser/ "
        "mudaram de estrutura."
    )
    doc = documentos[0]
    assert doc.get("codigo"), "Documento extraído sem campo 'codigo'."
    assert doc.get("url", "").startswith("https://www.edisontd.nl"), (
        "URL do documento fora do domínio esperado — parsing pode estar errado."
    )
