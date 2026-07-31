"""
Valida a extração de ano do EdisonTD em UM país, sem rodar o pipeline inteiro.

Contexto: até 2026-07-30 o scraper parava na listagem do país, onde o ano não
existe — resultado: 335/335 documentos com `ano_inicio: null` e todos os cards
do Jira com "(ND)". A correção abre a página de detalhe de cada modelo e lê o
campo "Model:" (ex: "003 - Model 2025").

Este script exercita exatamente esse caminho para um país e mostra o resultado
documento por documento, além do "ano de referência" (o mais recente entre os
passaportes), que é o valor que vai para o card.

Uso:
    .\\.venv\\Scripts\\python.exe scripts\\testar_ano_edisontd.py
    .\\.venv\\Scripts\\python.exe scripts\\testar_ano_edisontd.py AGO

Padrão: AGO (Angola) — foi o país usado para confirmar a estrutura da página.
Use um país com poucos modelos para o teste ser rápido; BRA tem 23.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import EDISON_ATRASO_DETALHE_S, EDISON_BUSCAR_ANO_DETALHE
from pipeline.tasks.consulta_edisontd import _scrape_edison

PAIS_PADRAO = "AGO"


def main(argv: list) -> int:
    alpha3 = (argv[1] if len(argv) > 1 else PAIS_PADRAO).upper()

    print(f"País: {alpha3}")
    print(f"Buscar ano na página de detalhe: {EDISON_BUSCAR_ANO_DETALHE}")
    print(f"Atraso entre páginas de detalhe: {EDISON_ATRASO_DETALHE_S}s")
    print("=" * 72)

    docs = _scrape_edison(alpha3)
    if docs is None:
        print("FALHOU: _scrape_edison retornou None (site inacessível ou Playwright).")
        return 1
    if not docs:
        print(f"Nenhum documento encontrado para {alpha3}.")
        return 1

    print(f"\n{len(docs)} documento(s):\n")
    com_ano = 0
    anos_passaporte = []
    for d in docs:
        ano = d.get("ano_inicio")
        if ano:
            com_ano += 1
        desc = (d.get("tipo_desc") or "")
        if "passport" in desc.lower() or "passaporte" in desc.lower():
            if isinstance(ano, int):
                anos_passaporte.append(ano)
        marca = "✓" if ano else "·"
        print(f"  {marca} ano={str(ano or '—'):>6}  modelo={str(d.get('modelo') or '—'):<22} {desc[:58]}")

    print("\n" + "=" * 72)
    print(f"Com ano: {com_ano}/{len(docs)}")
    if anos_passaporte:
        print(f"Anos de passaporte encontrados: {sorted(set(anos_passaporte))}")
        print(f"ANO DE REFERÊNCIA (mais recente): {max(anos_passaporte)}")
        print("  → é este valor que vai para o card como sugestão")
    else:
        print("Nenhum ano de passaporte extraído — a correção não funcionou para")
        print("este país. Verifique se o campo 'Model:' existe nas páginas de")
        print("detalhe dele (a estrutura foi confirmada em AGO/10269).")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
