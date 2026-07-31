"""
Abre a página individual de um modelo no EdisonTD e despeja o texto/HTML,
para descobrir ONDE fica o ano de emissão do documento.

POR QUE EXISTE
--------------
Descoberta em 2026-07-30: dos 335 documentos coletados em
reports/edison_paises.json, TODOS têm `ano_inicio: null`. O scraper para na
LISTAGEM do país (`/document-type-browser/{id}`), onde cada documento é só um
link `/model-browser/{id}` sem texto — provavelmente envolvendo a miniatura da
imagem. A regex de ano rodava sobre uma string que nunca continha ano.

Consequência: todos os cards do Jira saem com "(ND)", e a busca IA-web (que
deveria ser o TERCEIRO fallback) virou a única fonte de ano — e também falha.
Ou seja, o dado que justifica todo o scraping nunca foi colhido.

Hipótese a confirmar: o ano está na página individual do modelo, que o scraper
nunca abre. Este script abre uma dessas páginas e mostra o conteúdo, para a
correção ser feita sobre a estrutura REAL (o erro de assumir estrutura sem
verificar já custou caro neste projeto — ver histórico de _find_country_doc_url).

Uso:
    .\\.venv\\Scripts\\python.exe scripts\\inspecionar_modelo_edisontd.py
    .\\.venv\\Scripts\\python.exe scripts\\inspecionar_modelo_edisontd.py 7577

O argumento é o ID do modelo (padrão 10269, um passaporte nacional de Angola
presente no relatório atual).
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

ID_PADRAO = "10269"
BASE = "https://www.edisontd.nl"


def main(argv: list) -> int:
    modelo_id = argv[1] if len(argv) > 1 else ID_PADRAO
    url = f"{BASE}/model-browser/{modelo_id}"

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print("[ERRO] Playwright não instalado.")
        return 1

    from pipeline.tasks.consulta_edisontd import EDISON_COUNTRY_URL, _aceitar_disclaimer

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
        try:
            # Passa pelo disclaimer primeiro (mesma função usada pelo scraper).
            page.goto(EDISON_COUNTRY_URL, wait_until="networkidle", timeout=25_000)
            _aceitar_disclaimer(page, "INSPECT")

            print(f"Abrindo {url} ...")
            resp = page.goto(url, wait_until="networkidle", timeout=25_000)
            print(f"HTTP {resp.status if resp else '?'}\n")

            texto = page.inner_text("body")
            print("=" * 72)
            print("TEXTO DA PÁGINA (primeiros 3000 caracteres)")
            print("=" * 72)
            print(texto[:3000])

            # Procura anos no texto — é o que o scraper precisa achar.
            anos = re.findall(r"\b(?:19|20)\d{2}\b", texto)
            print("\n" + "=" * 72)
            print(f"ANOS ENCONTRADOS NO TEXTO: {sorted(set(anos))}")
            print("=" * 72)

            # Procura rótulos que normalmente acompanham a data, para saber
            # qual seletor usar na correção.
            for rotulo in (
                "issued", "Issued", "valid", "Valid", "date", "Date",
                "year", "Year", "introduc", "Introduc", "expir", "Expir",
            ):
                for m in re.finditer(rotulo, texto):
                    trecho = texto[max(0, m.start() - 60): m.start() + 90]
                    trecho = " ".join(trecho.split())
                    print(f"  [{rotulo}] …{trecho}…")
                    break  # só a primeira ocorrência de cada rótulo

            # Estrutura: tabelas/definição são os lugares típicos de metadados.
            print("\n" + "=" * 72)
            print("ESTRUTURA (tabelas / listas de definição encontradas)")
            print("=" * 72)
            estrut = page.evaluate(
                """
                () => {
                    const out = [];
                    document.querySelectorAll('table, dl').forEach((el, i) => {
                        out.push({
                            tag: el.tagName,
                            indice: i,
                            texto: el.innerText.trim().slice(0, 400),
                        });
                    });
                    return out;
                }
                """
            )
            if not estrut:
                print("  (nenhuma <table> nem <dl> — metadados devem estar em divs/spans)")
            for e in estrut[:6]:
                print(f"\n  <{e['tag']}> #{e['indice']}:")
                for linha in e["texto"].splitlines()[:12]:
                    print(f"      {linha}")

            saida = Path(__file__).resolve().parent.parent / f"modelo_{modelo_id}.html"
            saida.write_text(page.content(), encoding="utf-8")
            print(f"\nHTML completo salvo em: {saida}")
            return 0
        finally:
            browser.close()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
