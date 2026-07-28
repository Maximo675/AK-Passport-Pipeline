import os
from pathlib import Path
from prefect import flow

from pipeline.tasks.db_tasks import identificar_documentos_novos_vs_db
import sqlite3

DOWNLOADS = Path(os.environ["TEMP"]) / "akp_test_downloads2"
DB = Path(os.environ["TEMP"]) / "akp_test3.db"


@flow
def teste():
    return identificar_documentos_novos_vs_db(downloads_dir=DOWNLOADS, db_path=DB)


if __name__ == "__main__":
    r = teste()
    print("TOTAL new candidates:", len(r))
    by_country = {}
    for x in r:
        by_country.setdefault(x["country"], []).append(x["subtype"])
    for c, subs in by_country.items():
        print(c, len(subs), sorted(int(s) for s in subs))
