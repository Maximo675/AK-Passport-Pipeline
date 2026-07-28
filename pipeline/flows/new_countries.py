"""
Flow para detecção e download de novos países.
Identifica siglas Alpha-3 presentes no bucket mas ausentes na planilha,
e faz download apenas dos artefatos desses países novos.
"""
from __future__ import annotations

from pathlib import Path

from prefect import flow, get_run_logger

from pipeline.config import DB_PATH, DOWNLOADS_DIR, LISTS_DIR, PRADO_AUTO_ENRIQUECER, garantir_diretorios
from pipeline.tasks.consulta_documentos import enriquecer_paises_novos, gerar_relatorio_prado
from pipeline.tasks.consulta_ia_web import aplicar_fallback_ia_web
from pipeline.tasks.db_tasks import identificar_documentos_novos_vs_db
from pipeline.tasks.oci_tasks import baixar_artefatos, listar_todos_artefatos
from pipeline.tasks.report_tasks import gerar_galeria_uv
from pipeline.tasks.validation_tasks import (
    extrair_e_comparar_siglas,
    validar_zips,
)


@flow(name="novos_paises", log_prints=True)
def novos_paises() -> dict:
    """
    1. Lista todos os artefatos do bucket.
    2. Filtra apenas os que pertencem a países novos (não cadastrados na planilha).
    3. Faz download e valida os ZIPs.
    4. Gera galeria UV para revisão.
    """
    logger = get_run_logger()
    garantir_diretorios()

    # `listar_todos_artefatos` já classifica válido/inválido e trata os
    # inválidos internamente (ver pipeline/tasks/oci_tasks.py) — retorna só
    # os artefatos válidos.
    todos = listar_todos_artefatos()
    siglas_info = extrair_e_comparar_siglas(lista_artefatos=todos)

    paises_novos: list = list(siglas_info.get("nao_na_planilha", []))  # type: ignore[arg-type]
    if not paises_novos:
        logger.info("[NOVOS] Nenhum país novo detectado.")
        return {"paises_novos": [], "artefatos_baixados": 0, "prado": {}}

    logger.info(f"[NOVOS] Países novos encontrados: {paises_novos}")

    # Filtra artefatos dos países novos
    artefatos_novos = [
        nome for nome in todos
        if nome[:3] in set(paises_novos)
    ]

    pasta_novos = DOWNLOADS_DIR / "_novos_paises"
    baixar_artefatos(nomes=artefatos_novos, destino=pasta_novos)
    validar_zips(pasta=pasta_novos)
    gerar_galeria_uv(pasta_downloads=pasta_novos)

    # Verifica quais documentos baixados ainda não existem em nenhum banco
    docs_novos = identificar_documentos_novos_vs_db(
        downloads_dir=pasta_novos,
        db_path=DB_PATH,
    )
    if docs_novos:
        nomes_docs = [f"{d['country']}/{d['type']}/{d['subtype']}" for d in docs_novos]
        logger.info(f"[NOVOS] {len(docs_novos)} documento(s) sem treinamento: {nomes_docs}")
    LISTS_DIR.mkdir(parents=True, exist_ok=True)
    (LISTS_DIR / "siglas_novas.txt").write_text("\n".join(paises_novos), encoding="utf-8")

    # ── Consulta PRADO para enriquecer dados dos países novos ────────────────
    prado_resultado = {}
    if PRADO_AUTO_ENRIQUECER:
        logger.info("[NOVOS] Consultando PRADO para os países novos...")
        prado_resultado = enriquecer_paises_novos(paises_novos=paises_novos)
        prado_resultado = aplicar_fallback_ia_web(resultados=prado_resultado)
        gerar_relatorio_prado(resultados=prado_resultado)
    else:
        logger.info("[NOVOS] Enriquecimento PRADO desativado (AKP_PRADO_AUTO_ENRIQUECER=false).")

    return {
        "paises_novos": paises_novos,
        "artefatos_baixados": len(artefatos_novos),
        "docs_novos": docs_novos,
        "prado": prado_resultado,
    }


if __name__ == "__main__":
    novos_paises()
