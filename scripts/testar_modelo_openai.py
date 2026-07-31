"""
Testa a chamada de visão da OpenAI isoladamente, para descobrir por que o nó
"GPT-4o Vision" do n8n falha em 100% dos itens.

POR QUE ISOLAR
--------------
No n8n a mensagem de erro fica enterrada no painel de output, e o workflow leva
~20 min para rodar — mexer nele às cegas custa caro. Este script faz UMA
chamada mínima à API com exatamente os mesmos parâmetros do nó e imprime a
resposta crua, incluindo o corpo do erro.

Hipótese sob teste: os modelos mais novos da OpenAI trocaram `max_tokens` por
`max_completion_tokens` e vários aceitam apenas `temperature=1`. O nó envia
`max_tokens: 800` e `temperature: 0.1`, o que causaria erro de requisição
inválida em TODAS as chamadas — exatamente o sintoma observado.

O script testa três variantes e mostra qual passa:
  A) parâmetros atuais do nó      (max_tokens + temperature 0.1)
  B) parâmetros novos             (max_completion_tokens, sem temperature)
  C) só troca max_tokens          (max_completion_tokens + temperature 0.1)

Assim dá para saber se o problema é um parâmetro, os dois, ou outra coisa
(chave, cota, modelo inexistente).

Não usa imagem real do bucket: gera um PNG 8x8 em memória. O objetivo é validar
a ACEITAÇÃO da requisição, não a qualidade da análise.

Uso:
    .\\.venv\\Scripts\\python.exe scripts\\testar_modelo_openai.py
    .\\.venv\\Scripts\\python.exe scripts\\testar_modelo_openai.py gpt-4o

A chave é lida de AKP_OPENAI_API_KEY (.env do projeto) e nunca é impressa.
"""
from __future__ import annotations

import base64
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Importar config carrega o .env (load_dotenv) e resolve a chave.
from pipeline.config import OPENAI_API_KEY, OPENAI_WEB_SEARCH_MODEL  # noqa: F401

import requests

URL = "https://api.openai.com/v1/chat/completions"
MODELO_PADRAO = "gpt-5-chat-latest"  # o que está no nó do n8n hoje

def _png_teste() -> bytes:
    """
    Gera um PNG 64x64 válido em memória.

    Antes isto era uma string base64 escrita à mão, que a API rejeitava com
    "You uploaded an unsupported image" — mascarando o resultado do teste de
    parâmetros. Gerar com a Pillow garante um arquivo bem formado. 64x64 (e
    não 8x8) porque imagens muito pequenas às vezes são recusadas.
    """
    import io

    from PIL import Image, ImageDraw

    img = Image.new("RGB", (64, 64), (30, 30, 40))
    d = ImageDraw.Draw(img)
    # Algum conteúdo, pra não ser uma imagem completamente uniforme.
    d.rectangle([16, 16, 48, 48], outline=(200, 220, 255), width=3)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _payload_base(modelo: str) -> dict:
    return {
        "model": modelo,
        "messages": [
            {"role": "system", "content": "Responda apenas: ok"},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Isto e um teste. Responda: ok"},
                    {
                        "type": "image_url",
                        "image_url": {
                            "url": "data:image/png;base64,"
                            + base64.b64encode(_png_teste()).decode(),
                            "detail": "low",
                        },
                    },
                ],
            },
        ],
    }


def _tentar(nome: str, modelo: str, extra: dict) -> bool:
    body = _payload_base(modelo)
    body.update(extra)

    print(f"\n── {nome} ─────────────────────────────────────────")
    print(f"   modelo: {modelo}")
    print(f"   extra : {extra}")

    try:
        r = requests.post(
            URL,
            headers={
                "Authorization": f"Bearer {OPENAI_API_KEY}",
                "Content-Type": "application/json",
            },
            json=body,
            timeout=60,
        )
    except requests.RequestException as exc:
        print(f"   FALHA DE REDE: {type(exc).__name__}: {exc}")
        return False

    print(f"   HTTP {r.status_code}")
    if r.status_code == 200:
        try:
            texto = r.json()["choices"][0]["message"]["content"]
            print(f"   OK — resposta: {texto[:80]!r}")
        except Exception:
            print("   OK — 200, mas formato de resposta inesperado.")
        return True

    # Erro: imprime a mensagem da API, que é o que interessa.
    try:
        err = r.json().get("error", {})
        print(f"   ERRO tipo   : {err.get('type')}")
        print(f"   ERRO param  : {err.get('param')}")
        print(f"   ERRO mensagem: {err.get('message')}")
    except Exception:
        print(f"   corpo cru: {r.text[:500]}")
    return False


def _listar_modelos() -> int:
    """
    Lista os modelos que ESTA chave pode chamar (GET /v1/models).

    Fonte autoritativa: em vez de adivinhar nomes a partir de documentação ou
    memória, pergunta à própria API. Evita o ciclo de tentar nome inventado,
    tomar 404 e tentar outro.
    """
    try:
        r = requests.get(
            "https://api.openai.com/v1/models",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}"},
            timeout=30,
        )
    except requests.RequestException as exc:
        print(f"FALHA DE REDE: {type(exc).__name__}: {exc}")
        return 1

    if r.status_code != 200:
        print(f"HTTP {r.status_code}: {r.text[:400]}")
        return 1

    ids = sorted(m["id"] for m in r.json().get("data", []))
    print(f"{len(ids)} modelo(s) disponíveis para esta chave.\n")

    # Agrupa por família para facilitar a escolha. Não tenta inferir quais têm
    # visão (a API não expõe isso de forma confiável) — o teste real é chamar.
    familias: dict = {}
    for mid in ids:
        raiz = mid.split("-")[0]
        familias.setdefault(raiz, []).append(mid)

    for raiz in sorted(familias):
        print(f"── {raiz} ──")
        for mid in familias[raiz]:
            print(f"   {mid}")
        print()

    print("Para testar um candidato (visão + payload do nó):")
    print("   .\\.venv\\Scripts\\python.exe scripts\\testar_modelo_openai.py <modelo>")
    return 0


def main(argv: list) -> int:
    if len(argv) > 1 and argv[1] in ("--listar", "--list", "-l"):
        if not OPENAI_API_KEY:
            print("[ERRO] AKP_OPENAI_API_KEY não configurada no .env.")
            return 1
        return _listar_modelos()

    modelo = argv[1] if len(argv) > 1 else MODELO_PADRAO

    if not OPENAI_API_KEY:
        print("[ERRO] AKP_OPENAI_API_KEY não configurada no .env.")
        return 1
    print(f"Chave carregada: sim (…{OPENAI_API_KEY[-4:]})")
    print(f"Testando modelo: {modelo}")
    print("=" * 62)

    resultados = {
        "A) parametros atuais do no": _tentar(
            "A) parametros atuais do no (como esta no n8n)",
            modelo,
            {"max_tokens": 800, "temperature": 0.1},
        ),
        "B) max_completion_tokens, sem temperature": _tentar(
            "B) max_completion_tokens, sem temperature",
            modelo,
            {"max_completion_tokens": 800},
        ),
        "C) max_completion_tokens + temperature 0.1": _tentar(
            "C) max_completion_tokens + temperature 0.1",
            modelo,
            {"max_completion_tokens": 800, "temperature": 0.1},
        ),
    }

    print("\n" + "=" * 62)
    print("RESUMO")
    for nome, ok in resultados.items():
        print(f"  {'PASSOU ' if ok else 'FALHOU '} {nome}")

    if resultados["A) parametros atuais do no"]:
        print("\nO payload atual funciona — a causa da falha no n8n é OUTRA")
        print("(chave diferente na credencial do n8n, cota, ou tamanho da")
        print("imagem real em base64). Verifique a credencial 'DPF-Analyzer'.")
    elif resultados["B) max_completion_tokens, sem temperature"]:
        print("\nCONFIRMADO: o problema são os parâmetros. No nó do n8n, troque")
        print("  max_tokens: 800   ->   max_completion_tokens: 800")
        if not resultados["C) max_completion_tokens + temperature 0.1"]:
            print("  e REMOVA a linha 'temperature: 0.1' (o modelo só aceita o padrão)")
        else:
            print("  (temperature pode ficar como está)")
    else:
        print("\nNenhuma variante passou — provavelmente o modelo não existe")
        print("para esta chave, ou é um problema de chave/cota. Veja a mensagem")
        print("de erro acima e teste outro modelo, ex:")
        print("  .\\.venv\\Scripts\\python.exe scripts\\testar_modelo_openai.py gpt-4o")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
