from prefect import flow
from pipeline.tasks.db_tasks import identificar_documentos_novos_vs_db


@flow
def teste():
    return identificar_documentos_novos_vs_db()


if __name__ == "__main__":
    r = teste()
    print("TOTAL:", len(r))
    for x in r[:20]:
        print(x)
