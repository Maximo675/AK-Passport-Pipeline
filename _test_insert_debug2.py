import os
from pathlib import Path
from prefect import flow

from pipeline.tasks.db_tasks import identificar_documentos_novos_vs_db
import sqlite3

DOWNLOADS = Path(os.environ["TEMP"]) / "akp_test_downloads2"
DB = Path(os.environ["TEMP"]) / "akp_test2.db"


@flow
def teste():
    return identificar_documentos_novos_vs_db(downloads_dir=DOWNLOADS, db_path=DB)


if __name__ == "__main__":
    conn = sqlite3.connect(DB)
    before = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE country IN ('ARG','AGO')").fetchone()[0]
    conn.close()
    print("ARG+AGO rows before:", before)

    r = teste()
    print("TOTAL new candidates:", len(r))

    conn = sqlite3.connect(DB)
    after = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE country IN ('ARG','AGO')").fetchone()[0]
    nd_new = conn.execute(
        "SELECT country, type, subtype, model, status FROM DOCUMENT_ID "
        "WHERE country IN ('ARG','AGO') AND model='ND' ORDER BY country, subtype"
    ).fetchall()
    conn.close()
    print("ARG+AGO rows after:", after)
    print("New ND placeholder rows:")
    for row in nd_new:
        print(" ", row)
