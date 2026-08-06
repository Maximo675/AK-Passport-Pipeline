r"""
Descobre quais códigos alpha-3 NÃO casam com nenhum país no <select> do EdisonTD.

POR QUE ESTE SCRIPT EXISTE
==========================
`_find_country_doc_url` casa o país pelo NOME EM INGLÊS vindo do pycountry contra
o texto das <option> do country-browser. Quando os dois discordam, o país volta
com 0 documentos e o card sai sem evidência nenhuma — sem erro, sem aviso.

Casos confirmados em 2026-08-04, na migração:
  - CZE → pycountry diz "Czechia" (nome oficial atual); o site provavelmente
    ainda lista "Czech Republic".
  - BIH → falhou duas execuções seguidas.
  - RKS (Kosovo) → não tem código ISO oficial, o pycountry não resolve.
  - VAT → pycountry diz "Holy See"; o site pode listar "Vatican City".

Adivinhar esses apelidos um por um é justamente o tipo de chute que já custou
caro neste projeto. Este script troca o palpite por dados: lista o que o SITE
chama cada país e diz, para cada alpha-3, se o casamento funciona hoje.

O resultado alimenta o mapa de apelidos em `consulta_edisontd.py`.

USO
---
    .\.venv\Scripts\python.exe scripts\diagnosticar_paises_edisontd.py
    .\.venv\Scripts\python.exe scripts\diagnosticar_paises_edisontd.py CZE BIH VAT

Sem argumentos, testa todos os países de `PAISES_PRADO`. A lista completa de
nomes do site é gravada em `REPORTS_DIR/edison_nomes_paises.json` para consulta.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import (  # noqa: E402
    EDISON_COUNTRY_URL,
    PAISES_PRADO,
    REPORTS_DIR,
)
from pipeline.tasks.consulta_edisontd import (  # noqa: E402
    _aceitar_disclaimer,
    _alpha3_to_name,
    _find_country_doc_url,
    _playwright_disponivel,
)

SAIDA = REPORTS_DIR / "edison_nomes_paises.json"


def _todos_alpha3() -> list:
    """
    Todos os alpha-3 do pycountry, para varrer o mundo inteiro de uma vez.

    POR QUE ISSO PRECISOU EXISTIR (2026-08-05): a primeira versão testava só os
    62 países de `PAISES_PRADO`, achou 3 divergências e eu tratei o assunto como
    encerrado. Mas o Cabo Verde caiu em produção pelo MESMO motivo — o pycountry
    diz "Cabo Verde" e o site lista outro nome — e ele não está em PAISES_PRADO,
    então nunca foi testado.

    Descobrir isso um país por vez, quando o card já foi criado sem evidência, é
    o pior jeito possível. A varredura completa custa uma execução e fecha a
    classe inteira do problema: as <option> já estão na página, então cada país a
    mais é só uma comparação de string, sem requisição nova.
    """
    try:
        import pycountry
    except ImportError:
        return []
    return sorted(c.alpha_3 for c in pycountry.countries)


def main(argv: list) -> int:
    args = [a for a in argv[1:] if not a.startswith("--")]
    todos = "--todos" in argv[1:]

    if todos:
        alvos = _todos_alpha3()
        if not alvos:
            print("pycountry indisponível — não dá para varrer todos os países.")
            return 2
    else:
        alvos = [a.upper() for a in args] or sorted(PAISES_PRADO)

    if not _playwright_disponivel():
        print("Playwright indisponível. Rode: pip install playwright && playwright install chromium")
        return 2

    from playwright.sync_api import sync_playwright

    print("=" * 74)
    print("DIAGNÓSTICO DE CASAMENTO DE NOMES — EDISONTD")
    print("=" * 74)
    print(f"Países a testar: {len(alvos)}")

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
    page = ctx.new_page()

    ok: list = []
    falhos: list = []
    nomes_site: list = []

    try:
        # `domcontentloaded` e não `networkidle`: o site tem cookies analíticos e
        # o networkidle estourava com a página já utilizável (ver comentário no
        # Passo 1 de `_scrape_edison`).
        page.goto(EDISON_COUNTRY_URL, wait_until="domcontentloaded", timeout=30_000)
        _aceitar_disclaimer(page, "DIAG")

        # Aceitar o disclaimer redireciona para /about, que não tem o <select>.
        # Foi assim que este próprio script falhou na primeira execução, e é a
        # mesma causa dos países que voltavam com 0 documentos. Ver o Passo 3 de
        # `_scrape_edison`.
        def _tem_select() -> bool:
            # `state="attached"`: <option> não é "visível" para o Playwright
            # (não tem caixa própria), então o padrão `state="visible"` falharia
            # sempre — foi o que fez este script reportar "select não apareceu"
            # enquanto o dump mostrava 230 options na página.
            try:
                page.wait_for_selector("select option", state="attached", timeout=10_000)
                return True
            except Exception:
                return False

        def _dump(rotulo: str) -> None:
            """
            Registra o que a página REALMENTE é quando o <select> não aparece.

            Existe porque "o <select> não apareceu" não diz nada sobre a causa —
            pode ser redirect, disclaimer que voltou, bloqueio por excesso de
            requisições, erro 5xx ou mudança de layout. Sem isto, o passo seguinte
            é adivinhar; com isto, é ler.
            """
            REPORTS_DIR.mkdir(parents=True, exist_ok=True)
            try:
                url, titulo = page.url, page.title()
            except Exception:
                url, titulo = "?", "?"
            try:
                n_select = page.eval_on_selector_all("select", "e => e.length")
                n_option = page.eval_on_selector_all("select option", "e => e.length")
                n_form = page.eval_on_selector_all("form", "e => e.length")
                n_senha = page.eval_on_selector_all("input[type=password]", "e => e.length")
                texto = page.inner_text("body")[:600]
            except Exception as exc:
                n_select = n_option = n_form = n_senha = -1
                texto = f"(falha ao ler a página: {exc})"

            print(f"\n  --- ESTADO DA PÁGINA ({rotulo}) ---")
            print(f"  URL       : {url}")
            print(f"  Título    : {titulo}")
            print(f"  <select>  : {n_select}   <option>: {n_option}   "
                  f"<form>: {n_form}   input[password]: {n_senha}")
            print("  Texto visível (600 primeiros caracteres):")
            for linha in texto.splitlines()[:14]:
                if linha.strip():
                    print(f"    | {linha.strip()[:110]}")

            try:
                html_out = REPORTS_DIR / f"edison_dump_{rotulo}.html"
                html_out.write_text(page.content(), encoding="utf-8")
                png_out = REPORTS_DIR / f"edison_dump_{rotulo}.png"
                page.screenshot(path=str(png_out), full_page=True)
                print(f"  HTML salvo: {html_out}")
                print(f"  Print salvo: {png_out}")
            except Exception as exc:
                print(f"  (não deu para salvar HTML/print: {exc})")

        if not _tem_select():
            print("  (sem <select> após o disclaimer — voltando ao country-browser)")
            _dump("apos_disclaimer")
            page.goto(EDISON_COUNTRY_URL, wait_until="domcontentloaded", timeout=30_000)
            if not _tem_select():
                print("\n! O <select> de países não apareceu nem após recarregar.")
                _dump("apos_recarregar")
                print(
                    "\nLeia o texto acima e o HTML salvo: se falar de excesso de "
                    "requisições ou bloqueio, é limite de taxa do site (batemos "
                    "muito nele hoje) e a solução é esperar. Se mostrar o aviso/"
                    "disclaimer de novo, o clique de aceite não está persistindo."
                )
                return 1

        nomes_site = page.eval_on_selector_all(
            "select option",
            "els => els.map(e => ({nome: (e.textContent||'').trim(), url: e.getAttribute('value')}))",
        )
        # Só opções de PAÍS. A página tem dois <select> e o segundo é o de
        # IDIOMAS ("fr - French", "nl - Dutch"...). Sem este filtro, as sugestões
        # de apelido saíam com lixo perigoso — a primeira versão deste script
        # sugeriu `"GUF": "fr - French"` e `"MNP": "Turkish Republic of Northern
        # Cyprus"`, que se coladas teriam apontado território francês para uma
        # opção de idioma. Mesmo filtro de `_find_country_doc_url`.
        nomes_site = [
            n for n in nomes_site
            if n.get("nome") and "/document-type-browser/" in (n.get("url") or "")
        ]
        print(f"O site lista {len(nomes_site)} país(es).\n")

        SAIDA.parent.mkdir(parents=True, exist_ok=True)
        SAIDA.write_text(
            json.dumps(nomes_site, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        for alpha3 in alvos:
            nome_pycountry = _alpha3_to_name(alpha3)
            # Chama a função REAL de produção em vez de reimplementar o
            # casamento — se ela mudar, o diagnóstico acompanha sozinho.
            url = _find_country_doc_url(page, alpha3)
            if url:
                ok.append(alpha3)
            else:
                falhos.append((alpha3, nome_pycountry))
    finally:
        browser.close()
        pw.stop()

    print("-" * 74)
    print(f"Casaram: {len(ok)}/{len(alvos)}")

    if falhos:
        print(f"\nNÃO CASARAM ({len(falhos)}):\n")
        print(f"  {'alpha3':<8}{'nome do pycountry':<34}candidatos parecidos no site")
        print(f"  {'-'*8}{'-'*34}{'-'*40}")

        sugeridos: dict = {}
        for alpha3, nome in falhos:
            base = (nome or "").lower()
            # Casa por PALAVRA, não pelos 5 primeiros caracteres: "Cabo Verde"
            # e "Cape Verde" só têm "verde" em comum, e o prefixo "cabo " não
            # acharia nada. Ignora palavras curtas e genéricas, que casariam
            # meio mundo ("of", "the", "republic"...).
            # Palavras que casam meio mundo e produzem sugestão perigosa. As
            # direcionais entraram depois de "Northern Mariana Islands" ser
            # sugerido como "Turkish Republic of Northern Cyprus" — casou por
            # "Northern", e apareceu na seção de CANDIDATO ÚNICO, que se lê como
            # segura. Sugestão errada num lugar que parece confiável é pior que
            # nenhuma sugestão.
            ignorar = {
                "of", "the", "and", "republic", "democratic", "people", "state",
                "states", "island", "islands", "saint", "new", "former",
                "north", "south", "west", "east", "northern", "southern",
                "western", "eastern", "central", "outlying", "minor", "part",
                "french", "dutch", "british", "territories", "territory",
            }
            palavras = [
                p.strip("(),.")
                for p in base.replace("-", " ").replace(",", " ").split()
                if len(p) > 3 and p.strip("(),.").lower() not in ignorar
            ]
            parecidos = []
            for n in nomes_site:
                alvo = n["nome"].lower()
                if any(p in alvo for p in palavras):
                    parecidos.append(n["nome"])
            parecidos = parecidos[:4]
            if len(parecidos) == 1:
                sugeridos[alpha3] = parecidos[0]
            print(
                f"  {alpha3:<8}{str(nome or '(pycountry não resolve)'):<34}"
                f"{', '.join(parecidos) or '—'}"
            )

        if sugeridos:
            # Quando só existe um candidato, a escolha é inequívoca — então já
            # entrega o trecho pronto para colar, sem risco de eu ou você
            # transcrever errado 20 pares de nomes na mão.
            print("\nCandidato ÚNICO (colar em _ALIAS_NOME_EDISON de consulta_edisontd.py):\n")
            for alpha3, nome in sorted(sugeridos.items()):
                print(f'    "{alpha3}": "{nome}",')
            print(
                "\n  Os que têm mais de um candidato precisam de decisão humana —\n"
                "  cuidado com pegadinhas como 'Czechoslovakia (Former)'."
            )

        print(f"\nLista completa dos nomes do site: {SAIDA}")
    else:
        print("\nTodos casaram. Nenhum apelido necessário.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
