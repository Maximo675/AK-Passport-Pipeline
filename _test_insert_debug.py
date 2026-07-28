import os
from pathlib import Path
from prefect import flow

from pipeline.tasks.db_tasks import identificar_documentos_novos_vs_db
import sqlite3

DOWNLOADS = Path(os.environ["TEMP"]) / "akp_test_downloads"
DB = Path(os.environ["TEMP"]) / "akp_test.db"


@flow
def teste():
    return identificar_documentos_novos_vs_db(downloads_dir=DOWNLOADS, db_path=DB)


if __name__ == "__main__":
    conn = sqlite3.connect(DB)
    before = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE country='AND'").fetchone()[0]
    conn.close()
    print("AND rows before:", before)

    r = teste()
    print("TOTAL:", len(r))
    for x in r:
        print(x)

    conn = sqlite3.connect(DB)
    after = conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE country='AND'").fetchone()[0]
    print("AND rows:", conn.execute("SELECT * FROM DOCUMENT_ID WHERE country='AND'").fetchall())
    conn.close()
    print("AND rows after:", after)
