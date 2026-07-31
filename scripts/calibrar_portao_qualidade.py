"""
Calibra o portão de qualidade das camadas contra os documentos REAIS do bucket.

POR QUE EXISTE
--------------
Os limites em `pipeline/config.py` (contraste mínimo, saturação máxima, fração
máxima da máscara) foram escolhidos por estimativa, sem nunca ter visto a base
de verdade. Ligar o bloqueio com limites não calibrados tem dois modos de
falhar, os dois ruins: reprovar quase tudo (o dev não recebe nada pra treinar)
ou aprovar quase tudo (volta o problema dos documentos ilegíveis chegando na
anotação).

Este script responde empiricamente: dos modelos novos detectados na última
execução, quantos passariam pelo portão hoje, e quais critérios reprovam os
demais — com os valores medidos, não com achismo.

NÃO altera nada. Só lê os ZIPs, mede e imprime. Não chama GIMP, não cria card,
não mexe no banco.

Uso:
    .\\.venv\\Scripts\\python.exe scripts\\calibrar_portao_qualidade.py
    .\\.venv\\Scripts\\python.exe scripts\\calibrar_portao_qualidade.py 50

O argumento opcional é quantos documentos amostrar (padrão 40). Amostragem
espalhada pela lista, não os N primeiros — pra não viciar o resultado num
único país.
"""
from __future__ import annotations

import json
import shutil
import sys
import tempfile
import zipfile
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import (
    QUALIDADE_CONTRASTE_MIN_POR_CANAL,
    QUALIDADE_MASCARA_BLOQUEIA,
    QUALIDADE_MASCARA_FRACAO_MAX,
    QUALIDADE_SATURACAO_MAX,
    REPORTS_DIR,
)
from pipeline.tasks.annotation_tasks import gerar_mascara_uv_draft
from pipeline.tasks.qualidade_camadas import avaliar_camadas
from pipeline.tasks.validation_tasks import classificar_canal

AMOSTRA_PADRAO = 40


def _extrair_canais(zip_path: Path, destino: Path) -> dict:
    """Extrai um BMP por canal (Wh/Uv/Ir) do ZIP informado."""
    canais: dict = {}
    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            bname = Path(name).name
            if not bname.lower().endswith(".bmp"):
                continue
            canal = classificar_canal(bname)
            if canal and canal not in canais:
                alvo = destino / f"{canal}_{bname}"
                alvo.write_bytes(zf.read(name))
                canais[canal] = alvo
    return canais


def _testar_zip_especifico(padrao: str) -> int:
    """
    Mede um ZIP específico (busca por trecho do nome em DOWNLOADS_DIR).

    Serve para checar um documento que se SABE ser problemático — o teste que
    fecha o ciclo: se o portão reprova o caso ruim conhecido e aprova os
    demais, o filtro está discriminando de verdade.
    """
    from pipeline.config import DOWNLOADS_DIR

    achados = [p for p in Path(DOWNLOADS_DIR).rglob("*.zip") if padrao.lower() in p.name.lower()]
    if not achados:
        print(f"[ERRO] Nenhum ZIP contendo '{padrao}' em {DOWNLOADS_DIR}")
        return 1

    print(f"Encontrado(s) {len(achados)} ZIP(s) com '{padrao}':")
    tmp = Path(tempfile.mkdtemp(prefix="akp_zipcheck_"))
    try:
        for zip_path in achados[:5]:
            print("\n" + "=" * 78)
            print(f"ZIP: {zip_path.name}")
            work = tmp / zip_path.stem
            work.mkdir(parents=True, exist_ok=True)
            canais = _extrair_canais(zip_path, work)
            print(f"Camadas no ZIP: {sorted(canais)}")

            mascara = None
            if canais.get("Uv"):
                try:
                    mascara = gerar_mascara_uv_draft(canais["Uv"], work / "mask.png")
                except Exception as exc:
                    print(f"  (falha ao gerar máscara: {exc})")

            r = avaliar_camadas(
                {c: canais.get(c) for c in ("Wh", "Uv", "Ir")}, mascara_path=mascara
            )
            print(f"VEREDITO: {'APROVADO' if r.aprovado else 'REPROVADO'}")
            for canal in ("Wh", "Uv", "Ir"):
                if canal in r.metricas:
                    print(f"  {r.metricas[canal].resumo()}")
            if r.fracao_mascara is not None:
                print(f"  máscara: {r.fracao_mascara * 100:.1f}% da imagem marcada")
            for p in r.problemas:
                print(f"  PROBLEMA → {p}")
            for a in r.avisos:
                print(f"  AVISO    → {a}")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main(argv: list) -> int:
    # Modo 1: medir um ZIP específico (útil pra checar um caso ruim conhecido)
    #   python scripts/calibrar_portao_qualidade.py --zip AUS_ICAO_Ak_Err_12
    if len(argv) > 2 and argv[1] == "--zip":
        return _testar_zip_especifico(argv[2])

    amostra = int(argv[1]) if len(argv) > 1 else AMOSTRA_PADRAO

    docs_path = REPORTS_DIR / "documentos_novos.json"
    if not docs_path.exists():
        print(f"[ERRO] {docs_path} não existe. Rode o pipeline uma vez primeiro.")
        return 1

    docs = json.loads(docs_path.read_text(encoding="utf-8"))
    if not docs:
        print("[ERRO] documentos_novos.json está vazio.")
        return 1

    # Amostragem espalhada (passo constante) em vez dos N primeiros.
    passo = max(1, len(docs) // amostra)
    selecao = docs[::passo][:amostra]

    print(f"Documentos novos no relatório : {len(docs)}")
    print(f"Amostrando                    : {len(selecao)} (1 a cada {passo})")
    print(f"Contraste mínimo por canal    : {QUALIDADE_CONTRASTE_MIN_POR_CANAL}")
    print(f"Saturação máxima              : {QUALIDADE_SATURACAO_MAX}")
    print(f"Máscara: limite={QUALIDADE_MASCARA_FRACAO_MAX} "
          f"bloqueia={'SIM' if QUALIDADE_MASCARA_BLOQUEIA else 'não (só avisa)'}")
    print("=" * 78)

    tmp = Path(tempfile.mkdtemp(prefix="akp_calibra_"))
    aprovados = 0
    zip_ausente = 0
    motivos = Counter()
    # Valores medidos, pra decidir limites com base na distribuição real.
    medidos: dict = defaultdict(list)
    exemplos_aprovados: list = []
    exemplos_reprovados: list = []

    try:
        for i, d in enumerate(selecao, 1):
            zip_path = Path(str(d.get("zip_path") or ""))
            rotulo = f"{d.get('country')}/{d.get('type')}/{d.get('subtype')}"

            if not zip_path.is_file():
                zip_ausente += 1
                motivos["ZIP de origem não está mais no disco"] += 1
                continue

            work = tmp / f"doc{i}"
            work.mkdir(parents=True, exist_ok=True)
            try:
                canais = _extrair_canais(zip_path, work)
            except Exception as exc:
                motivos[f"erro ao abrir ZIP ({type(exc).__name__})"] += 1
                continue

            mascara = None
            if canais.get("Uv"):
                try:
                    mascara = gerar_mascara_uv_draft(canais["Uv"], work / "mask.png")
                except Exception:
                    mascara = None

            r = avaliar_camadas(
                {c: canais.get(c) for c in ("Wh", "Uv", "Ir")},
                mascara_path=mascara,
            )

            for canal, m in r.metricas.items():
                medidos[f"{canal}.contraste"].append(m.contraste)
                medidos[f"{canal}.saturacao"].append(m.fracao_saturada)
            if r.fracao_mascara is not None:
                medidos["mascara.fracao"].append(r.fracao_mascara)

            if r.aprovado:
                aprovados += 1
                if len(exemplos_aprovados) < 5:
                    exemplos_aprovados.append((rotulo, zip_path.name))
            else:
                for p in r.problemas:
                    # Agrupa por tipo de problema, sem os números específicos.
                    chave = p.split("(")[0].strip().rstrip("—").strip()
                    motivos[chave] += 1
                if len(exemplos_reprovados) < 8:
                    exemplos_reprovados.append((rotulo, zip_path.name, r.problemas))

        total = len(selecao)
        reprovados = total - aprovados - zip_ausente

        print(f"\nRESULTADO: {aprovados} aprovado(s) | {reprovados} reprovado(s) "
              f"| {zip_ausente} sem ZIP no disco  (de {total})")
        if total:
            print(f"Taxa de aprovação: {aprovados / total * 100:.0f}%")

        print("\n── Motivos de reprovação (agrupados) ──")
        if motivos:
            for motivo, n in motivos.most_common():
                print(f"  {n:4d}x  {motivo}")
        else:
            print("  (nenhum)")

        print("\n── Distribuição dos valores medidos ──")
        print("  (use isto pra escolher limites: se o contraste real da base fica")
        print("   todo acima do mínimo, o limite não está atrapalhando)")
        for chave in sorted(medidos):
            vals = sorted(medidos[chave])
            if not vals:
                continue
            n = len(vals)
            p10 = vals[int(n * 0.10)]
            p50 = vals[int(n * 0.50)]
            p90 = vals[min(n - 1, int(n * 0.90))]
            print(f"  {chave:22s} min={vals[0]:.3f}  p10={p10:.3f}  "
                  f"mediana={p50:.3f}  p90={p90:.3f}  max={vals[-1]:.3f}")

        if exemplos_aprovados:
            print("\n── Exemplos APROVADOS (bons candidatos pra demonstrar) ──")
            for rotulo, nome in exemplos_aprovados:
                print(f"  {rotulo:16s} {nome}")

        if exemplos_reprovados:
            print("\n── Exemplos REPROVADOS (com motivo detalhado) ──")
            for rotulo, nome, problemas in exemplos_reprovados:
                print(f"  {rotulo:16s} {nome}")
                for p in problemas:
                    print(f"      → {p}")

        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
