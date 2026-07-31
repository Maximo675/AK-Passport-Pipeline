"""
Regera SÓ o relatório consolidado, sem rodar o pipeline inteiro.

Por que existe: o pipeline completo leva ~20 minutos (varre 557 mil artefatos
do bucket). O relatório consolidado, porém, é montado apenas a partir de
arquivos que já estão no disco — o banco SQLite e os JSONs em reports/. Então
dá para regerá-lo em segundos, o que permite conferir/ajustar o relatório sem
esperar uma execução completa nem depender do OCI.

Uso:
    .\\.venv\\Scripts\\python.exe scripts\\regerar_relatorio_consolidado.py

Requisitos: uma execução anterior do pipeline já ter gravado
reports/documentos_novos.json (é o que traz os modelos novos e a ligação com
os ZIPs de origem via hash perceptual).
"""
from __future__ import annotations

import sys
from pathlib import Path

# Permite rodar como script solto (python scripts/...) sem instalar o pacote.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from prefect import flow

from pipeline.config import DB_PATH, DOWNLOADS_DIR, PATH_PAISES_ISO, REPORTS_DIR
from pipeline.tasks.report_tasks import gerar_relatorio_consolidado


@flow(name="regerar-relatorio-consolidado", log_prints=True)
def regerar() -> Path:
    """
    Flow mínimo só para dar contexto Prefect à task — `gerar_relatorio_consolidado`
    usa `get_run_logger()`, que exige estar dentro de um flow/task run.
    """
    return gerar_relatorio_consolidado(
        downloads_dir=DOWNLOADS_DIR,
        db_path=DB_PATH,
        reports_dir=REPORTS_DIR,
        paises_iso_path=PATH_PAISES_ISO,
    )


def main() -> int:
    print(f"Banco     : {DB_PATH}")
    print(f"Reports   : {REPORTS_DIR}")
    print(f"Downloads : {DOWNLOADS_DIR}")
    print("-" * 60)

    docs_novos = REPORTS_DIR / "documentos_novos.json"
    if not docs_novos.exists():
        print(
            f"[AVISO] {docs_novos} não existe — o relatório vai sair só com o "
            "inventário do banco, sem os modelos novos. Rode o pipeline uma "
            "vez para gerar esse arquivo."
        )

    csv_path = regerar()
    print("-" * 60)
    print(f"OK — relatório em: {csv_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
