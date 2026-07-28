"""
Flow de validação do banco de dados.
Tenta resolver o ano de registros 'ND' via OCR e só então marca como
inutilizáveis os que continuarem sem data. Pode ser agendado
independentemente do flow principal.
"""
from __future__ import annotations

from pathlib import Path
from typing import Optional

from prefect import flow, get_run_logger

from pipeline.config import DB_PATH, DOWNLOADS_DIR
from pipeline.tasks.db_tasks import (
    atualizar_anos_ocr,
    exportar_csv_powerbi,
    marcar_sem_data_inutilizavel,
)


@flow(name="validar_banco", log_prints=True)
def validar_banco(
    db_path: Optional[Path] = None,
    downloads_dir: Optional[Path] = None,
    exportar_csv: bool = True,
) -> dict:
    """
    Valida o banco SQLite:
    1. Tenta resolver o ano de registros 'ND' via OCR (OcrJsonOut_*.json dos
       ZIPs em downloads_dir) — feito ANTES de descartar qualquer coisa.
    2. Marca como 'unusable' os registros que continuarem sem data (model='ND').
    3. Exporta CSV atualizado para PowerBI.
    """
    logger = get_run_logger()
    db_path = Path(db_path) if db_path else DB_PATH
    downloads_dir = Path(downloads_dir) if downloads_dir else DOWNLOADS_DIR

    resolvidos = atualizar_anos_ocr(downloads_dir=downloads_dir, db_path=db_path)
    marcados = marcar_sem_data_inutilizavel(db_path=db_path)
    csv_path = None

    if exportar_csv:
        csv_path = exportar_csv_powerbi(db_path=db_path)

    logger.info(
        f"[VALIDATE] {resolvidos} registro(s) com ano resolvido via OCR, "
        f"{marcados} registro(s) continuaram sem data e foram marcados como inutilizáveis."
    )
    return {
        "resolvidos_via_ocr": resolvidos,
        "marcados_inutilizaveis": marcados,
        "csv_exportado": str(csv_path) if csv_path else None,
    }


if __name__ == "__main__":
    validar_banco()
