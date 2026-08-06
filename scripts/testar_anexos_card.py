r"""
Chama os endpoints de anexo de um card, na mão, e mostra a resposta completa.

POR QUE ESTE SCRIPT EXISTE
==========================
Quando um card sai sem evidência ou sem o ZIP, o n8n engole o motivo: os dois nós
têm `continueOnFail: true`, então a falha não aparece como erro em lugar nenhum.
Descobrir a causa exigia abrir a execução no n8n e caçar a saída do nó.

Aqui você chama os MESMOS endpoints que o n8n chama, com os dados de agora, e vê
a resposta inteira — inclusive o corpo do erro HTTP, que é onde o FastAPI põe o
`detail` explicando o que faltou.

Também resolve o 401: a chave da API mora no `.env`, que só entra em
`os.environ` quando `pipeline.config` é importado. Chamar o endpoint com `curl`
ou com um `python -c` cru falha por falta da chave, não por problema no card.

ATENÇÃO: isto ANEXA ARQUIVOS DE VERDADE no card informado. Use `--so-ver` para
inspecionar o que seria anexado, sem tocar no Jira.

USO
---
    .\.venv\Scripts\python.exe scripts\testar_anexos_card.py TP-206 AGO
    .\.venv\Scripts\python.exe scripts\testar_anexos_card.py TP-206 AGO --tipo P --subtipo 3
    .\.venv\Scripts\python.exe scripts\testar_anexos_card.py TP-206 AGO --so-ver

`--tipo`/`--subtipo` importam para o ZIP: sem eles, a escolha do artefato bruto
não consegue casar `{COD}_{TIPO}_{SUBTIPO}_` e pode pegar outra captura do mesmo
país. Pegue os valores no próprio card.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Importar o config é o que dispara `load_dotenv()` e coloca AKP_API_KEY em
# os.environ. Sem isto, toda chamada volta 401.
import pipeline.config  # noqa: E402,F401
from pipeline.api.server import _anos_sugeridos_por_pais  # noqa: E402

BASE_PADRAO = "http://127.0.0.1:8000"


def _chamar(url: str, chave: str) -> None:
    req = urllib.request.Request(url, method="POST", headers={"X-API-Key": chave})
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            corpo = json.load(resp)
        print(f"  HTTP {resp.status}")
        print("  " + json.dumps(corpo, indent=2, ensure_ascii=False).replace("\n", "\n  "))
    except urllib.error.HTTPError as exc:
        # O corpo do erro é a parte útil: é onde vem o `detail` do FastAPI
        # dizendo, por exemplo, em qual pasta ele procurou as camadas.
        bruto = exc.read().decode("utf-8", "replace")
        print(f"  HTTP {exc.code} — {exc.reason}")
        try:
            print("  " + json.dumps(json.loads(bruto), indent=2, ensure_ascii=False).replace("\n", "\n  "))
        except ValueError:
            print(f"  {bruto[:1000]}")
    except urllib.error.URLError as exc:
        print(f"  FALHOU ao conectar: {exc.reason}")
        print("  A API está rodando? Confira o --base.")


def main(argv: list) -> int:
    ap = argparse.ArgumentParser(description="Testa os anexos de um card do Jira.")
    ap.add_argument("issue_key", help="Chave do card (ex: TP-206)")
    ap.add_argument("cod", help="Alpha-3 do país (ex: AGO)")
    ap.add_argument(
        "--artefato", default=None,
        help="Nome do ZIP bruto de origem (ex: AGO_ICAO_Ak_Err_11_178....zip). "
             "É o jeito CONFIÁVEL de garantir as camadas do documento do card; "
             "está na descrição, em 'Artefato de origem'.",
    )
    ap.add_argument("--tipo", default=None, help="Tipo do documento (pouco útil, ver docstring)")
    ap.add_argument("--subtipo", default=None, help="Subtipo do documento (idem)")
    ap.add_argument("--base", default=BASE_PADRAO, help=f"URL da API (default {BASE_PADRAO})")
    ap.add_argument(
        "--so-ver", action="store_true",
        help="Só inspeciona o que existe; NÃO chama a API nem anexa nada",
    )
    args = ap.parse_args(argv[1:])

    cod = args.cod.upper()
    chave = os.environ.get("AKP_API_KEY", "")

    print("=" * 74)
    print(f"CARD {args.issue_key} — PAÍS {cod}")
    print("=" * 74)
    print(f"API              : {args.base}")
    print(f"Chave da API lida: {'sim' if chave else 'NÃO — vai dar 401'}")

    # ── O que o relatório diz, e o que existe no disco ────────────────────────
    sug = (_anos_sugeridos_por_pais() or {}).get(cod) or {}
    print(f"\nNo relatório     : {'sim' if sug else 'NÃO — país ausente'}")
    if sug:
        print(f"  fonte          : {sug.get('fonte')}")
        print(f"  modelo         : {sug.get('modelo')}")
        print(f"  ano            : {sug.get('ano')}")
        print(f"  url            : {sug.get('url_fonte')}")
        p = sug.get("print_evidencia")
        print(f"  print          : {'existe' if p and Path(p).is_file() else 'AUSENTE'}  {p}")
        imgs = sug.get("imagens_referencia") or {}
        if not imgs:
            print("  imagens        : NENHUMA no relatório")
        for rot, cam in imgs.items():
            ok = Path(cam).is_file()
            print(f"  imagem         : {'existe' if ok else 'AUSENTE'}  {rot}")

    if args.so_ver:
        print("\n[--so-ver] Nada foi chamado nem anexado.")
        return 0

    print("\n" + "-" * 74)
    print("POST /jira/anexar-evidencia")
    _chamar(f"{args.base}/jira/anexar-evidencia/{args.issue_key}/{cod}", chave)

    print("\n" + "-" * 74)
    print("POST /jira/anexar-zip")
    url_zip = f"{args.base}/jira/anexar-zip/{args.issue_key}/{cod}"
    query = {
        k: v
        for k, v in (
            ("artefato", args.artefato),
            ("tipo", args.tipo),
            ("subtipo", args.subtipo),
        )
        if v
    }
    if query:
        url_zip += "?" + urllib.parse.urlencode(query)
    if not args.artefato:
        print(
            "  (sem --artefato: o ZIP pode pegar OUTRA captura do país. tipo/subtipo\n"
            "   não resolvem isso — vêm do vocabulário do banco, não do nome do\n"
            "   arquivo bruto. Pegue 'Artefato de origem' na descrição do card.)"
        )
    _chamar(url_zip, chave)

    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
