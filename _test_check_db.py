import sqlite3
from pathlib import Path

db_path = Path.home() / "akpassfilter" / "passports.db"
conn = sqlite3.connect(db_path)
print("ND rows:", conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID WHERE model='ND'").fetchone()[0])
print("total rows:", conn.execute("SELECT COUNT(*) FROM DOCUMENT_ID").fetchone()[0])
print("ARG rows:")
for row in conn.execute("SELECT country, type, subtype, model, status FROM DOCUMENT_ID WHERE country='ARG' ORDER BY subtype"):
    print(" ", row)
