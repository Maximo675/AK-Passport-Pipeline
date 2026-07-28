"""
Limpeza dos placeholders 'ND' inseridos por `identificar_documentos_novos_vs_db`.

Diagnostico (sessao de debug de 2026-07-27): a comparacao por hash perceptual
usada por essa funcao para decidir se um documento baixado e "genuinamente
novo" e pouco confiavel quando a captura UV mistura dados pessoais (nome,
foto, DNI) com o padrao fixo de seguranca -- e o documento nao fica
posicionado de forma consistente entre capturas (varias tentativas de
alinhamento de imagem nao deram resultado). Isso fragmentou, na pratica, um
unico modelo real em dezenas de linhas 'ND' por pais (ex: ARG tinha so 3
modelos curados mas acumulou placeholders ate o subtype 45+).

Como o vinculo com o hash/zip_path original de cada linha historica foi
perdido (`reports/documentos_novos.json` e sobrescrito a cada execucao), nao
da pra recuperar com certeza quais linhas realmente representam o mesmo
modelo. Este script assume, por pais, que todos os placeholders
(type='P', model='ND', status='active') sao fragmentos do mesmo modelo ainda
nao curado, e colapsa cada grupo em uma unica linha (mantendo o menor
subtype). Isso e uma heuristica, nao uma certeza -- por isso o modo padrao e
so relatorio (dry-run); a exclusao real exige --apply.
"""
from __future__ import annotations

import argparse
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import DB_PATH  # noqa: E402


def analisar(db_path: Path) -> list[dict]:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    rows = conn.execute(
        "SELECT id, country, subtype FROM DOCUMENT_ID "
        "WHERE type='P' AND model='ND' AND status='active' "
        "ORDER BY country, subtype"
    ).fetchall()
    conn.close()

    por_pais: dict[str, list[tuple[int, int]]] = {}
    for doc_id, country, subtype in rows:
        por_pais.setdefault(country, []).append((doc_id, int(subtype)))

    plano = []
    for country, entradas in sorted(por_pais.items()):
        if len(entradas) < 2:
            continue
        entradas.sort(key=lambda t: t[1])
        manter_id, manter_subtype = entradas[0]
        remover = entradas[1:]
        plano.append({
            "country": country,
            "total": len(entradas),
            "manter_subtype": manter_subtype,
            "remover_ids": [doc_id for doc_id, _ in remover],
            "remover_subtypes": [sub for _, sub in remover],
        })
    return plano


def aplicar(db_path: Path, plano: list[dict]) -> int:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    total_removidos = 0
    for item in plano:
        ids = item["remover_ids"]
        conn.executemany("DELETE FROM DOCUMENT_ID WHERE id=?", [(i,) for i in ids])
        total_removidos += len(ids)
    conn.commit()
    conn.close()
    return total_removidos


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DB_PATH, help="Caminho do passports.db")
    parser.add_argument("--apply", action="store_true", help="Executa a exclusao de verdade (por padrao so mostra o plano)")
    args = parser.parse_args()

    db_path = args.db
    if not db_path.is_file():
        print(f"Banco nao encontrado: {db_path}")
        return

    plano = analisar(db_path)
    if not plano:
        print("Nenhum grupo de placeholders duplicados encontrado.")
        return

    total_manter = len(plano)
    total_remover = sum(len(item["remover_ids"]) for item in plano)
    print(f"{len(plano)} pais(es) com placeholders 'ND' fragmentados:\n")
    for item in plano:
        print(
            f"  {item['country']}: {item['total']} linhas ND "
            f"-> mantem subtype {item['manter_subtype']}, "
            f"remove {len(item['remover_ids'])} (subtypes {item['remover_subtypes']})"
        )
    print(f"\nTOTAL: manter {total_manter} placeholder(s) representativo(s), remover {total_remover} linha(s) duplicada(s).")

    if not args.apply:
        print("\n[DRY-RUN] Nenhuma alteracao foi feita. Rode novamente com --apply para executar de verdade.")
        return

    backup_path = db_path.with_name(f"{db_path.stem}.backup_{datetime.now():%Y%m%d_%H%M%S}{db_path.suffix}")
    shutil.copy2(db_path, backup_path)
    print(f"\nBackup criado em: {backup_path}")

    removidos = aplicar(db_path, plano)
    print(f"Concluido: {removidos} linha(s) removida(s) de {db_path}")


if __name__ == "__main__":
    main()
