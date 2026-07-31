"""
Cria/renova a sessão persistente do PRADO, com uma passada manual pelo bot-check.

CONTEXTO
--------
O PRADO (Conselho da UE) protege o site com um bot-check ("Checking your
browser before accessing a GSC Managed Website"). Testado ao vivo em 2026-07:
NENHUMA configuração de automação passa — Chromium headless, Chromium com
janela visível + stealth patches, e Chrome real (channel="chrome") todos ficam
presos no desafio. Só um Chrome comum, dirigido por uma pessoa, resolve.

Custo medido desse bloqueio: na execução de 2026-07-30, 690 modelos novos
ficaram em AGUARDA_INVESTIGACAO (escanteio) por falta de confirmação externa —
justamente os europeus, que dependem do PRADO. Os 657 restantes, cobertos pelo
EdisonTD, passaram para MODELO_NOVO (prontos para treino).

A ESTRATÉGIA
------------
Em vez de tentar disfarçar a automação (retorno decrescente, já esgotado), a
verificação é resolvida UMA VEZ por um humano, e a sessão fica salva em disco
num perfil de navegador persistente (PRADO_USER_DATA_DIR). As execuções
seguintes do pipeline reaproveitam esse perfil e entram já verificadas.

É um passo manual recorrente, sim — do mesmo tipo da "limpeza" periódica da
base da DPF. Não é elegante, mas é honesto e funciona, o que é melhor que a
situação atual (cobertura europeia zerada).

USO
---
    .\\.venv\\Scripts\\python.exe scripts\\autenticar_prado.py

Abre uma janela do navegador no PRADO. Resolva o desafio (aguarde a página
carregar de verdade / marque a checkbox se aparecer) e volte ao terminal para
confirmar. O script então valida a sessão sozinho, buscando os documentos do
Brasil, e reporta se funcionou.

Depois disso, para o pipeline reprocessar os países europeus, apague o cache
envenenado da execução bloqueada:
    del C:\\Users\\maximo.silva\\akpassfilter\\prado_cache.json
(os valores "0 documentos" gravados enquanto o PRADO estava bloqueado)
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import PRADO_USER_DATA_DIR

CANARIO = "BRA"


def main() -> int:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print("[ERRO] Playwright não instalado. Rode: pip install playwright")
        return 1

    from pipeline.tasks.consulta_documentos import (
        PRADO_BASE,
        _STEALTH_ARGS,
        _STEALTH_INIT_SCRIPT,
        _CONTEXTO_KWARGS,
        _scrape_prado,
    )

    perfil = Path(PRADO_USER_DATA_DIR)
    perfil.mkdir(parents=True, exist_ok=True)
    print(f"Perfil persistente: {perfil}")
    print("-" * 70)

    pw = sync_playwright().start()
    try:
        # headless=False é essencial aqui: o ponto do script é justamente
        # permitir a intervenção humana no desafio.
        ctx = pw.chromium.launch_persistent_context(
            str(perfil),
            headless=False,
            args=_STEALTH_ARGS,
            **_CONTEXTO_KWARGS,
        )
        ctx.add_init_script(_STEALTH_INIT_SCRIPT)
        page = ctx.pages[0] if ctx.pages else ctx.new_page()

        url = f"{PRADO_BASE}/prado-start-page.html"
        print(f"Abrindo {url} ...")
        page.goto(url, wait_until="domcontentloaded", timeout=60_000)

        print()
        print("=" * 70)
        print("AGORA É COM VOCÊ, na janela do navegador que abriu:")
        print("  1. Espere a mensagem 'Checking your browser' desaparecer.")
        print("  2. Se aparecer checkbox/desafio, resolva.")
        print("  3. Confirme que a página do PRADO carregou de verdade")
        print("     (menu, textos, links — não a tela de verificação).")
        print("=" * 70)
        input("Quando a página estiver carregada, aperte ENTER aqui... ")

        # Guarda os cookies antes de fechar, só para relatar duração.
        cookies = ctx.cookies()
        print(f"\nCookies salvos no perfil: {len(cookies)}")
        duraveis = [c for c in cookies if c.get("expires", -1) and c.get("expires", -1) > 0]
        print(f"  Com data de expiração (duráveis): {len(duraveis)}")
        print(f"  De sessão (morrem ao fechar)    : {len(cookies) - len(duraveis)}")
        if duraveis:
            from datetime import datetime, timezone

            proximo = min(c["expires"] for c in duraveis)
            venc = datetime.fromtimestamp(proximo, tz=timezone.utc)
            print(f"  Primeiro a expirar: {venc.isoformat()} (UTC)")
        else:
            print("  ATENÇÃO: nenhum cookie durável — a sessão pode não sobreviver")
            print("  ao fechamento do navegador. Nesse caso, esta abordagem não")
            print("  resolve e o PRADO continua exigindo intervenção a cada execução.")

        ctx.close()
    finally:
        pw.stop()

    # ── Validação real: o pipeline consegue usar o perfil salvo? ──────────
    print()
    print("=" * 70)
    print(f"Validando: consultando {CANARIO} pelo caminho normal do pipeline")
    print("(usa o perfil salvo, sem intervenção manual)")
    print("=" * 70)

    docs = _scrape_prado(CANARIO)
    if docs is None:
        print("RESULTADO: falhou — _scrape_prado retornou None (erro/timeout).")
        return 1
    if not docs:
        print("RESULTADO: sessão NÃO funcionou — 0 documentos extraídos.")
        print("O bot-check provavelmente reapareceu. Duas leituras possíveis:")
        print("  - o cookie é de sessão e não sobreviveu ao fechamento; ou")
        print("  - a verificação está atrelada a algo além de cookie.")
        print("Nesse caso, esta abordagem não resolve — vale registrar como")
        print("limitação e manter o EdisonTD como fonte externa principal.")
        return 1

    print(f"RESULTADO: FUNCIONOU — {len(docs)} documento(s) extraído(s) para {CANARIO}.")
    for d in docs[:5]:
        print(f"  {d['codigo']:16s} {d.get('tipo_desc', '')}")
    print()
    print("Próximos passos:")
    print("  1. Apague o cache envenenado (0 docs gravados durante o bloqueio):")
    print(r"     del C:\Users\maximo.silva\akpassfilter\prado_cache.json")
    print("  2. Rode o pipeline: os 31 países europeus serão reconsultados.")
    print("  3. Rode este script de novo daqui alguns dias para medir se a")
    print("     sessão continua válida (define a frequência do passo manual).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
