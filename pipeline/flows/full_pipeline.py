"""
Flow principal do pipeline AK Passport.

Etapas:
  1. Listar todos os artefatos do bucket OCI
  2. Identificar artefatos com prefixo inválido → deletar
  3. Extrair e comparar siglas → detectar países novos
  4. Baixar artefatos filtrados (por país + erro)
  5. Validar ZIPs (Wh/Uv/Ir)
  6. Criar/migrar banco SQLite
  7. Marcar registros sem data como inutilizáveis
  8. Gerar embeddings e atualizar métricas
  9. Exportar CSV para PowerBI
 10. Gerar relatório de erros JSON
 11. Gerar galeria UV HTML por país

Uso:
    python -m pipeline.flows.full_pipeline
    python -m pipeline.flows.full_pipeline --paises BRA CHL --erros 11 12
"""
from __future__ import annotations

import argparse
import datetime
import json
import sys
from pathlib import Path
from typing import List, Optional

# Garante UTF-8 no terminal Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")  # type: ignore[union-attr]

from prefect import flow, get_run_logger
from prefect.task_runners import ThreadPoolTaskRunner

from pipeline.logging_config import silenciar_ruido_prefect
from pipeline.config import (
    DB_PATH,
    DOWNLOADS_DIR,
    ERROS_PADRAO,
    EDISON_FALLBACK_PRADO,
    IMGS_UV_DIR,
    LIST_DOWNLOAD,
    LIST_INVALIDOS,
    LISTS_DIR,
    PAISES_PRADO,
    PATH_LAYERS_JSON,
    PATH_SECURITY_EXE,
    PRADO_AUTO_ENRIQUECER,
    REGIAO,
    REGIOES,
    REPORTS_DIR,
    garantir_diretorios,
)
from pipeline.tasks.consulta_documentos import enriquecer_paises_novos, gerar_relatorio_prado
from pipeline.tasks.consulta_edisontd import enriquecer_paises_edisontd, gerar_relatorio_edisontd
from pipeline.tasks.db_tasks import (
    atualizar_anos_ocr,
    atualizar_metricas,
    criar_banco,
    exportar_csv_powerbi,
    gerar_embeddings,
    identificar_documentos_novos_vs_db,
    inserir_documentos_de_pasta,
    marcar_sem_data_inutilizavel,
    pre_filtrar_candidatos_novos,
)
from pipeline.tasks.oci_tasks import (
    baixar_artefatos,
    deletar_artefatos,
    listar_por_filtro,
    listar_todos_artefatos,
    upload_banco,
)
from pipeline.tasks.report_tasks import gerar_galeria_uv, gerar_relatorio_consolidado, gerar_relatorio_erros_json
from pipeline.tasks.validation_tasks import (
    extrair_e_comparar_siglas,
    identificar_artefatos_invalidos,
    validar_zips,
)


# ─── HELPERS DE LOG ──────────────────────────────────────────────────

def _etapa(logger, num: str, desc: str) -> None:
    """Imprime um cabeçalho visual de etapa nos logs."""
    linha = "─" * 60
    logger.info(linha)
    logger.info("  ETAPA %s — %s", num, desc)
    logger.info(linha)


# ─── FALLBACK PRADO → EDISONTD ────────────────────────────────────────────────

def _paises_sem_resultado(resultados: dict) -> List[str]:
    """
    Alpha-3 que voltaram da fonte sem NENHUM documento.

    `enriquecer_paises_novos` / `enriquecer_paises_edisontd` devolvem
    `{alpha3: {"documentos": [...], "total": N, ...}}`. Um país com `total == 0`
    não contribui com nada para `_anos_sugeridos_por_pais` — o card sai sem ano,
    sem link, sem print e sem imagem de referência.
    """
    return sorted(
        alpha3 for alpha3, r in (resultados or {}).items()
        if not (r or {}).get("total")
    )


def _fallback_edisontd(logger, resultado_prado: dict, motivo: str) -> None:
    """
    Reconsulta no EdisonTD os países que o PRADO não conseguiu responder.

    Ver a justificativa completa em `EDISON_FALLBACK_PRADO` (config.py): o PRADO
    está bloqueado por bot-check, e sem isto todo card de país europeu nasce sem
    evidência nenhuma.

    Falha aqui é registrada e engolida de propósito: o fallback é um ganho
    oportunista, e o pipeline não pode ser derrubado por uma segunda fonte que
    também esteja fora do ar.
    """
    if not EDISON_FALLBACK_PRADO:
        return

    orfaos = _paises_sem_resultado(resultado_prado)
    if not orfaos:
        return

    # "sem passaporte", não "sem documento": `resultado_prado` já vem filtrado
    # por `apenas_passaportes` (consulta_documentos.py). Um país onde o PRADO
    # respondeu, mas só com visto/identidade, também cai aqui — e o log precisa
    # dizer a verdade sobre o que foi constatado.
    logger.warning(
        "  PRADO não retornou PASSAPORTE para %d país(es): %s",
        len(orfaos), orfaos,
    )
    logger.info(
        "  EdisonTD [fallback: %s] — tentando os mesmos %d país(es). "
        "O EdisonTD cataloga países da UE (verificado 2026-07-31: 230 países, "
        "LUX com 49 modelos); a divisão por PAISES_PRADO é convenção de "
        "roteamento, não limitação da fonte.",
        motivo, len(orfaos),
    )
    try:
        resultado_fb = enriquecer_paises_edisontd(paises=orfaos)
        gerar_relatorio_edisontd(resultados=resultado_fb)
    except Exception as exc:  # noqa: BLE001
        logger.error("  Fallback EdisonTD falhou (segue sem ele): %s", exc)
        return

    recuperados = [a for a, r in (resultado_fb or {}).items() if (r or {}).get("total")]
    if recuperados:
        logger.info(
            "  Fallback recuperou evidência para %d/%d país(es): %s",
            len(recuperados), len(orfaos), sorted(recuperados),
        )
    else:
        logger.warning(
            "  Fallback não encontrou nada para nenhum dos %d país(es). "
            "Os cards desses países sairão sem evidência externa.",
            len(orfaos),
        )


# ─── SUB-FLOW: PROCESSAR UM PAÍS ─────────────────────────────────────────────

@flow(name="processar_pais", log_prints=True)
def processar_pais(pais: str, erros: List[str]) -> dict:
    """
    Sub-flow que processa um único país: filtra, baixa, valida ZIPs
    e gera galeria UV.
    """
    # Também aqui, e não só no flow principal: quando este sub-flow é chamado
    # direto (ou num processo separado), o logging do Prefect é montado do zero
    # e o filtro precisa ser reanexado. É idempotente, então não custa nada.
    silenciar_ruido_prefect()
    logger = get_run_logger()

    nomes = listar_por_filtro(paises=[pais], erros=erros)

    if not nomes:
        logger.info("[%s] Nenhum artefato encontrado no bucket.", pais)
        return {"pais": pais, "baixados": 0, "validos": 0, "invalidos": 0,
                "pulados_banco": 0, "pulados_jira": 0}

    # ── Pré-filtro: descarta o que já está no banco local ou já tem card
    #    aberto no Jira, ANTES de gastar download + IA com isso.
    filtro = pre_filtrar_candidatos_novos(nomes=nomes)
    nomes_filtrados = filtro["para_baixar"]
    n_banco = len(filtro["ja_no_banco"])
    n_jira = len(filtro["ja_tem_card_jira"])

    if n_banco or n_jira:
        logger.info(
            "[%s] Pré-filtro: %d já treinado(s) no banco, %d já com card Jira aberto — economizando download+IA nesses.",
            pais, n_banco, n_jira,
        )

    if not nomes_filtrados:
        logger.info("[%s] Nada novo após pré-filtro (tudo já treinado ou já em triagem no Jira).", pais)
        return {"pais": pais, "baixados": 0, "validos": 0, "invalidos": 0,
                "pulados_banco": n_banco, "pulados_jira": n_jira}

    logger.info("[%s] %d artefato(s) genuinamente novo(s) → iniciando download...", pais, len(nomes_filtrados))
    pasta_pais = DOWNLOADS_DIR / pais
    baixar_artefatos(nomes=nomes_filtrados, destino=pasta_pais)

    resultado_zips = validar_zips(pasta=pasta_pais)
    gerar_galeria_uv(pasta_downloads=pasta_pais, pais_filtro=pais)

    v = len(resultado_zips["validos"])
    i = len(resultado_zips["invalidos"])
    logger.info("[%s] Concluído — %d válido(s), %d inválido(s).", pais, v, i)
    return {
        "pais": pais, "baixados": len(nomes_filtrados), "validos": v, "invalidos": i,
        "pulados_banco": n_banco, "pulados_jira": n_jira,
    }


# ─── FLOW PRINCIPAL ───────────────────────────────────────────────────────────

@flow(
    name="ak_passport_pipeline",
    description="Pipeline completo: OCI → validação → banco → relatórios",
    log_prints=True,
)
def ak_passport_pipeline(
    paises: Optional[List[str]] = None,
    erros: Optional[List[str]] = None,
    regiao: Optional[str] = None,
    deletar_invalidos: bool = True,
    gerar_banco: bool = True,
    fazer_upload_banco: bool = False,
    paises_paralelo: bool = True,
    full_scan: bool = False,
) -> dict:
    """
    Executa o pipeline completo de QA de passaportes.

    Args:
        paises:            Lista explícita de siglas Alpha-3 (sobrescreve detecção automática).
        erros:             Códigos de erro a filtrar. None = usa ERROS_PADRAO.
        regiao:            Nome de região para filtrar o bucket (ex: "europa"). None = todos.
        deletar_invalidos: Se True, remove do bucket artefatos com prefixo inválido.
        gerar_banco:       Se True, regenera embeddings e métricas no SQLite.
        fazer_upload_banco:Se True, faz upload do SQLite para o bucket OCI ao final.
        paises_paralelo:   Se True, processa cada país em sub-flow concorrente.
        full_scan:         Se True, força a varredura completa do bucket (Etapa 1/6)
                            mesmo quando `paises`/`regiao` já restringem o escopo.
                            Se False (padrão) e `paises` ou `regiao` forem informados,
                            pula a varredura completa e lista só o recorte pedido —
                            evita horas de listagem + estouro de memória em buckets
                            grandes quando você já sabe o que quer processar.
    """
    silenciar_ruido_prefect()
    logger = get_run_logger()
    garantir_diretorios()

    paises_fixos = paises
    erros = erros or ERROS_PADRAO
    regiao_ativa = (regiao or REGIAO or "").strip().lower().replace(" ", "_") or None
    inicio = datetime.datetime.now()

    # ── Decide se faz varredura completa do bucket ou listagem já filtrada ──
    escopo_restrito = bool(paises_fixos) or bool(regiao_ativa)
    pular_varredura_completa = escopo_restrito and not full_scan

    linha = "═" * 60
    logger.info(linha)
    logger.info("  AK PASSPORT PIPELINE — %s", inicio.strftime("%Y-%m-%d %H:%M:%S"))
    logger.info(
        "  Modo    : %s",
        ("países fixos=" + str(paises_fixos)) if paises_fixos
        else ("região=" + regiao_ativa) if regiao_ativa
        else "auto (todos os países do bucket)",
    )
    logger.info(
        "  Varredura: %s",
        "COMPLETA (full_scan=True)" if full_scan
        else "FILTRADA (pulando listagem total do bucket)" if pular_varredura_completa
        else "completa (nenhum país/região informado)",
    )
    logger.info("  Erros   : %s", erros)
    logger.info("  PRADO   : %s", "ativado" if PRADO_AUTO_ENRIQUECER else "desativado")
    logger.info("  EdisonTD: %s", "configurado" if (PRADO_AUTO_ENRIQUECER) else "desativado")
    logger.info(linha)

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "1/6", "Listando artefatos do bucket OCI")
    if pular_varredura_completa:
        _paises_para_listagem = paises_fixos if paises_fixos else sorted(REGIOES.get(regiao_ativa, set()))
        todos = listar_por_filtro(paises=_paises_para_listagem, erros=erros)
        logger.info(
            "  %d artefato(s) encontrado(s) no recorte filtrado (%s) — varredura completa do bucket pulada.",
            len(todos), _paises_para_listagem,
        )
    else:
        todos = listar_todos_artefatos()
        logger.info("  %d artefato(s) encontrado(s) no bucket.", len(todos))

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "2/6", "Identificando e removendo artefatos inválidos")
    separados = identificar_artefatos_invalidos(lista_artefatos=todos)
    invalidos = separados["invalidos"]

    if invalidos:
        LISTS_DIR.mkdir(parents=True, exist_ok=True)
        LIST_INVALIDOS.write_text("\n".join(invalidos), encoding="utf-8")
        if deletar_invalidos:
            logger.info("  %d artefato(s) inválido(s) → removendo do bucket.", len(invalidos))
            deletar_artefatos(nomes=invalidos)
        else:
            logger.info("  %d artefato(s) inválido(s) (deletar=False, apenas listados).", len(invalidos))
    else:
        logger.info("  Nenhum artefato inválido encontrado.")

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "3/6", "Detectando países e montando fila de processamento")
    if pular_varredura_completa:
        logger.info(
            "  Detecção de país novo desativada nesta rodada (varredura filtrada) — "
            "rode com full_scan=True periodicamente para checar países fora da planilha."
        )
        paises_novos: List[str] = []
        fonte_planilha: str = "não verificado (varredura filtrada)"
        siglas_bucket = sorted({p.upper() for p in (paises_fixos or [])})
    else:
        siglas_info = extrair_e_comparar_siglas(lista_artefatos=separados["validos"])
        paises_novos = list(siglas_info.get("nao_na_planilha", []))  # type: ignore[arg-type]
        fonte_planilha = str(siglas_info.get("fonte_planilha", "desconhecida"))
        siglas_bucket = sorted(
            set(siglas_info["todas"] or []) - set(siglas_info["nao_oficiais"] or [])  # type: ignore[arg-type]
        )

    if paises_fixos:
        paises = paises_fixos
        logger.info("  Lista explícita fornecida: %s", paises)
    elif regiao_ativa:
        regiao_codigos = REGIOES.get(regiao_ativa, set())
        paises = [p for p in siglas_bucket if p in regiao_codigos]
        logger.info(
            "  Região '%s': %d país(es) com artefatos no bucket: %s",
            regiao_ativa, len(paises), paises,
        )
    else:
        paises = siglas_bucket
        logger.info("  Modo auto-bucket: %d país(es) detectados: %s", len(paises), paises)

    if paises_novos:
        logger.info(
            "  NOVOS NA PLANILHA (%d): %s",
            len(paises_novos), paises_novos,
        )
        (LISTS_DIR / "siglas_novas.txt").write_text("\n".join(paises_novos), encoding="utf-8")
        if PRADO_AUTO_ENRIQUECER:
            # ── Roteamento: PRADO só para países europeus/associados ──────────
            novos_prado  = [p for p in paises_novos if p in PAISES_PRADO]
            novos_edison = [p for p in paises_novos if p not in PAISES_PRADO]

            if novos_prado:
                logger.info(
                    "  PRADO [motivo: país desconhecido na planilha] — %d país(es): %s",
                    len(novos_prado), novos_prado,
                )
                prado_resultado = enriquecer_paises_novos(paises_novos=novos_prado)
                gerar_relatorio_prado(resultados=prado_resultado)
                _fallback_edisontd(
                    logger, prado_resultado, "país desconhecido na planilha"
                )

            if novos_edison:
                logger.info(
                    "  EdisonTD [motivo: país não europeu, fora do PRADO] — %d país(es): %s",
                    len(novos_edison), novos_edison,
                )
                edison_resultado = enriquecer_paises_edisontd(paises=novos_edison)
                gerar_relatorio_edisontd(resultados=edison_resultado)

            if not novos_prado and not novos_edison:
                logger.info("  Nenhuma fonte disponível para enriquecimento.")
        else:
            logger.info("  Enriquecimento desativado (AKP_PRADO_AUTO_ENRIQUECER=false).")
    else:
        logger.info("  Nenhum país desconhecido na planilha.")

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "4/6", f"Baixando e validando artefatos ({len(paises)} país(es))")
    resultados_paises = []
    for idx, p in enumerate(paises, 1):
        logger.info("  [%d/%d] Processando %s...", idx, len(paises), p)
        resultados_paises.append(processar_pais(pais=p, erros=erros))

    total_baixados  = sum(r["baixados"]  for r in resultados_paises)
    total_validos   = sum(r["validos"]   for r in resultados_paises)
    total_invalidos = sum(r["invalidos"] for r in resultados_paises)
    logger.info(
        "  Downloads concluídos — %d artefato(s): %d válido(s), %d inválido(s).",
        total_baixados, total_validos, total_invalidos,
    )

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "5/6", "Identificando documentos novos vs referências")
    _n_ref = sum(len(list(IMGS_UV_DIR.glob(ext))) for ext in ("*.jpg", "*.bmp", "*.png"))
    logger.info(
        "  Comparando downloads contra: banco local + banco externo + %d imagens de referência UV.",
        _n_ref,
    )

    gerar_relatorio_erros_json(
        lista_artefatos=separados["validos"],
        output_path=REPORTS_DIR / "contagem_erros_icao_no_icao.json",
    )

    docs_novos: List[dict] = identificar_documentos_novos_vs_db(
        downloads_dir=DOWNLOADS_DIR,
        db_path=DB_PATH,
    )
    paises_com_docs_novos = sorted({d["country"] for d in docs_novos})

    if docs_novos:
        logger.info(
            "  RESULTADO: %d modelo(s) novo(s) não treinado(s) em %d país(es): %s",
            len(docs_novos), len(paises_com_docs_novos), paises_com_docs_novos,
        )
        for d in docs_novos:
            logger.info("    + %s / tipo %s / subtipo %s", d["country"], d["type"], d["subtype"])
        if PRADO_AUTO_ENRIQUECER:
            pendentes = [p for p in paises_com_docs_novos if p not in paises_novos]
            if pendentes:
                # ── Roteamento: PRADO só para países europeus/associados ──────
                pendentes_prado  = [p for p in pendentes if p in PAISES_PRADO]
                pendentes_edison = [p for p in pendentes if p not in PAISES_PRADO]

                if pendentes_prado:
                    logger.info(
                        "  PRADO [motivo: modelo novo em país europeu já cadastrado] — %d país(es): %s",
                        len(pendentes_prado), pendentes_prado,
                    )
                    prado_resultado_docs = enriquecer_paises_novos(paises_novos=pendentes_prado)
                    gerar_relatorio_prado(resultados=prado_resultado_docs)
                    _fallback_edisontd(
                        logger, prado_resultado_docs,
                        "modelo novo em país europeu já cadastrado",
                    )

                if pendentes_edison:
                    logger.info(
                        "  EdisonTD [motivo: modelo novo em país não europeu já cadastrado] — %d país(es): %s",
                        len(pendentes_edison), pendentes_edison,
                    )
                    edison_resultado_docs = enriquecer_paises_edisontd(paises=pendentes_edison)
                    gerar_relatorio_edisontd(resultados=edison_resultado_docs)
    else:
        logger.info("  Todos os modelos baixados já constam nas referências. Nada novo.")

    # ──────────────────────────────────────────────────────────────
    _etapa(logger, "6/6", "Atualizando banco de dados SQLite")
    if gerar_banco:
        criar_banco(db_path=DB_PATH, limpar=False)

        _has_ref = any(
            IMGS_UV_DIR.rglob(ext)
            for ext in ("*.jpg", "*.jpeg", "*.png", "*.bmp")
        )
        if _has_ref:
            pasta_imgs_db = IMGS_UV_DIR
            logger.info("  Fonte das imagens: %s", IMGS_UV_DIR)
        else:
            logger.warning(
                "  AVISO: IMGS_UV_DIR vazia (%s). Usando DOWNLOADS_DIR como fonte.",
                IMGS_UV_DIR,
            )
            pasta_imgs_db = DOWNLOADS_DIR

        inserir_documentos_de_pasta(pasta_imgs=pasta_imgs_db, db_path=DB_PATH)
        # IMPORTANTE: tenta resolver o ano via OCR (dados já presentes nos ZIPs
        # baixados) ANTES de marcar como inutilizável quem ainda estiver 'ND'.
        # Rodar na ordem inversa (como era antes) descartava documentos que o
        # próprio pipeline conseguiria resolver sozinho logo em seguida — o
        # "escanteio" deve ser o último recurso, não o primeiro.
        atualizar_anos_ocr(downloads_dir=DOWNLOADS_DIR, db_path=DB_PATH)
        marcar_sem_data_inutilizavel(db_path=DB_PATH)

        if PATH_SECURITY_EXE.exists():
            gerar_embeddings(pasta_imgs=IMGS_UV_DIR, db_path=DB_PATH)

        if PATH_LAYERS_JSON.exists():
            atualizar_metricas(pasta_imgs=IMGS_UV_DIR, db_path=DB_PATH)

        exportar_csv_powerbi(db_path=DB_PATH)

        # Relatório consolidado — classifica cada modelo por status final
        gerar_relatorio_consolidado(
            downloads_dir=DOWNLOADS_DIR,
            db_path=DB_PATH,
            reports_dir=REPORTS_DIR,
        )

        if fazer_upload_banco:
            upload_banco(db_path=DB_PATH)
    else:
        logger.info("  Geração de banco desativada (--sem-banco).")

    # ── Sumário final ──────────────────────────────────────────────
    fim = datetime.datetime.now()
    duracao = (fim - inicio).total_seconds()

    # Lê o relatório consolidado (gerado na etapa 6) para o sumário
    _rel_path = REPORTS_DIR / "relatorio_consolidado.json"
    _rel_dados: list = []
    if _rel_path.exists():
        try:
            import json as _json
            _rel_dados = _json.loads(_rel_path.read_text(encoding="utf-8"))
        except Exception:
            pass

    from collections import Counter as _Counter
    _status_count = _Counter(r.get("STATUS") for r in _rel_dados)

    sumario = {
        "inicio": inicio.isoformat(),
        "fim": fim.isoformat(),
        "duracao_segundos": duracao,
        "varredura_completa": not pular_varredura_completa,
        "total_artefatos": len(todos),
        "invalidos_removidos": len(invalidos) if deletar_invalidos else 0,
        "paises_novos": paises_novos,
        "docs_novos": docs_novos,
        "fonte_planilha": fonte_planilha,
        "paises_processados": resultados_paises,
        "classificacao": dict(_status_count),
    }

    (REPORTS_DIR / "sumario_ultima_execucao.json").write_text(
        json.dumps(sumario, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    logger.info(linha)
    logger.info("  PIPELINE CONCLUÍDO em %.1fs", duracao)
    logger.info("  Artefatos no bucket : %d%s", len(todos), " (varredura filtrada)" if pular_varredura_completa else "")
    logger.info("  Inválidos removidos : %d", len(invalidos) if deletar_invalidos else 0)
    logger.info("  Países processados  : %d", len(paises))
    logger.info("  Países novos        : %d  %s", len(paises_novos), paises_novos or "")
    logger.info("  Modelos novos       : %d  (ver reports/documentos_novos.json)", len(docs_novos))
    if _status_count:
        logger.info("  ─── Classificação dos modelos ──────────────────────")
        logger.info("  ✅ Confirmados          : %d", _status_count.get("CONFIRMADO", 0))
        logger.info("  🔍 Modelos novos        : %d  (precisam de treino)", _status_count.get("MODELO_NOVO", 0))
        logger.info("  ⏳ Aguardam investigação: %d  (escanteio)", _status_count.get("AGUARDA_INVESTIGACAO", 0))
        logger.info("  🚫 Sem data             : %d  (escanteio)", _status_count.get("SEM_DATA", 0))
        logger.info("  → Ver: reports/relatorio_consolidado.csv")
    logger.info(linha)
    return sumario


# ─── CLI ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AK Passport Pipeline")
    parser.add_argument("--paises", nargs="*", default=None, help="Siglas Alpha-3 explícitas (sobrescreve auto-detecção)")
    parser.add_argument("--erros", nargs="*", default=None, help="Códigos de erro (ex: 11 12 13)")
    parser.add_argument("--regiao", default=None,
        help="Região geográfica: america_do_sul | america_central | america_do_norte | europa | africa | asia | oceania")
    parser.add_argument("--sem-deletar", dest="deletar", action="store_false", help="Não deletar inválidos do bucket")
    parser.add_argument("--sem-banco", dest="banco", action="store_false", help="Pular geração do banco")
    parser.add_argument("--upload-banco", action="store_true", help="Fazer upload do banco ao OCI ao final")
    parser.add_argument("--sequencial", action="store_true", help="Processar países sequencialmente")
    parser.add_argument("--full-scan", action="store_true",
        help="Força varredura completa do bucket mesmo com --paises/--regiao definidos")
    args = parser.parse_args()

    ak_passport_pipeline(
        paises=args.paises,
        erros=args.erros,
        regiao=args.regiao,
        deletar_invalidos=args.deletar,
        gerar_banco=args.banco,
        fazer_upload_banco=args.upload_banco,
        paises_paralelo=not args.sequencial,
        full_scan=args.full_scan,
    )