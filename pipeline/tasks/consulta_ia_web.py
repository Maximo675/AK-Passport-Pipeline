"""
Consulta de "última milha" via IA com busca na web (OpenAI Responses API).

Terceiro nível de fallback — só entra em ação quando as fontes estruturadas
já falharam:
  - Nível PAÍS: PRADO ([consulta_documentos.py](consulta_documentos.py)) e
    EdisonTD ([consulta_edisontd.py](consulta_edisontd.py)) não retornaram
    nenhum documento pra aquele país.
  - Nível DOCUMENTO: o OCR do próprio arquivo (`atualizar_anos_ocr` em
    db_tasks.py) não conseguiu extrair o ano do documento escaneado.

Diferente do PRADO/EdisonTD (catálogos oficiais estruturados), aqui a IA faz
busca livre na web — por isso o resultado SEMPRE vem acompanhado das URLs
usadas como fonte (campo "citacoes"), pra permitir auditoria manual antes de
confiar no dado. Nunca inventa: se não achar nada conclusivo, retorna None
(nível documento) ou lista vazia (nível país).

Pré-requisito:
  AKP_OPENAI_API_KEY definida no ambiente (conta OpenAI com acesso à
  Responses API e à ferramenta `web_search_preview`).
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from prefect import get_run_logger, task

from pipeline.config import (
    IA_WEB_FALLBACK_ATIVO,
    OPENAI_API_KEY,
    OPENAI_WEB_SEARCH_MODEL,
    PATH_IA_WEB_CACHE,
    PATH_IA_WEB_CACHE_DOC,
)

_log = logging.getLogger(__name__)

OPENAI_RESPONSES_URL = "https://api.openai.com/v1/responses"


# ─── CACHE LOCAL ──────────────────────────────────────────────────────────────

def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.is_file():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            _log.warning("[IA-WEB] Cache corrompido, ignorado: %s", exc)
    return {}


def _save_cache(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


# ─── CHAMADA BAIXO NÍVEL — OPENAI RESPONSES API + WEB SEARCH ─────────────────

def _buscar_web_ia(system: str, pergunta: str, timeout: int = 45) -> Optional[Dict[str, Any]]:
    """
    Chama a Responses API da OpenAI com a ferramenta `web_search_preview`
    habilitada. Retorna dict com `texto` (resposta do modelo) e `citacoes`
    (lista de URLs usadas como fonte), ou None se a chave não estiver
    configurada ou a chamada falhar.
    """
    if not OPENAI_API_KEY:
        _log.warning("[IA-WEB] AKP_OPENAI_API_KEY não configurada — busca desabilitada.")
        return None

    body = {
        "model": OPENAI_WEB_SEARCH_MODEL,
        "tools": [{"type": "web_search_preview"}],
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": pergunta},
        ],
    }

    try:
        resp = requests.post(
            OPENAI_RESPONSES_URL,
            headers={
                "Authorization": f"Bearer {OPENAI_API_KEY}",
                "Content-Type": "application/json",
            },
            json=body,
            timeout=timeout,
        )
        resp.raise_for_status()
    except requests.RequestException as exc:
        _log.warning("[IA-WEB] Falha na chamada à OpenAI: %s", exc)
        return None

    data = resp.json()
    texto = ""
    citacoes: List[str] = []

    for item in data.get("output", []):
        if item.get("type") != "message":
            continue
        for bloco in item.get("content", []):
            if bloco.get("type") == "output_text":
                texto += bloco.get("text", "")
                for anot in bloco.get("annotations", []):
                    if anot.get("type") == "url_citation" and anot.get("url"):
                        citacoes.append(anot["url"])

    if not texto:
        _log.warning("[IA-WEB] Resposta da OpenAI sem texto utilizável.")
        return None

    return {"texto": texto, "citacoes": sorted(set(citacoes))}


def _extrair_json(texto: str) -> Optional[Dict[str, Any]]:
    """Extrai o primeiro bloco JSON válido de uma resposta em texto livre."""
    limpo = re.sub(r"^```json\s*|^```\s*|```$", "", texto.strip(), flags=re.MULTILINE).strip()
    try:
        return json.loads(limpo)
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{.*\}", texto, re.DOTALL)
    if match:
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            return None
    return None


# ─── NÍVEL DOCUMENTO: ano de um modelo específico ────────────────────────────

@task(name="consultar_ano_documento_ia", retries=1, retry_delay_seconds=10)
def consultar_ano_documento_ia(
    country: str,
    tipo: str,
    subtipo: str,
    contexto_extra: str = "",
    forcar_atualizacao: bool = False,
    cache_path: Optional[Path] = None,
) -> Optional[Dict[str, Any]]:
    """
    Último recurso pra achar o ano de um documento específico, usado quando
    o OCR do próprio arquivo (`atualizar_anos_ocr`) não conseguiu.

    Resultado é cacheado por (country, tipo, subtipo) — a busca na web NÃO é
    determinística (rodar a mesma pergunta duas vezes pode achar fontes
    diferentes e retornar anos diferentes), então sem cache a mesma consulta
    poderia dar respostas inconsistentes entre execuções do fluxo semanal.
    Use `forcar_atualizacao=True` pra ignorar o cache e buscar de novo.

    Retorna None se IA_WEB_FALLBACK_ATIVO=false, chave ausente, ou a busca
    não achar nada conclusivo. Caso contrário retorna:
        {"ano": "2016", "confianca": "alta"|"media"|"baixa",
         "justificativa": "...", "citacoes": [...]}
    """
    logger = get_run_logger()

    if not IA_WEB_FALLBACK_ATIVO:
        return None

    cache_path = Path(cache_path) if cache_path else PATH_IA_WEB_CACHE_DOC
    cache = _load_cache(cache_path)
    chave = f"{country.upper()}_{tipo.upper()}_{subtipo}"

    if not forcar_atualizacao and chave in cache:
        entrada = cache[chave]
        logger.info(
            "[IA-WEB] %s/%s/%s — cache (ano=%s, confiança=%s).",
            country, tipo, subtipo, entrada.get("ano"), entrada.get("confianca"),
        )
        # Cache também guarda resultados "não encontrado" (ano=None) pra evitar
        # rebuscar toda semana um caso já confirmado sem fonte — mas o retorno
        # pro chamador precisa continuar sendo None nesse caso (ver contrato
        # da função e de `/marcas/buscar-ano`, que checam `if not resultado`).
        return entrada if entrada.get("ano") else None

    system = (
        "Você é um pesquisador especializado em documentos de identidade e passaportes ICAO. "
        "Use busca na web pra responder com precisão. NUNCA invente um ano — se não achar "
        "uma fonte confiável, diga que não sabe. Responda APENAS com um JSON válido, sem "
        "markdown, no formato exato: "
        '{"ano": "AAAA ou null", "confianca": "alta|media|baixa", '
        '"justificativa": "string curta", "encontrado": true ou false, '
        '"fontes": ["URL real da(s) fonte(s) usada(s), vazio se não souber a URL exata"]}'
    )
    pergunta = (
        f"Em que ano o passaporte do país de código ICAO/alpha-3 '{country}', "
        f"tipo de documento '{tipo}', subtipo '{subtipo}', foi introduzido ou "
        f"passou a ser emitido nesse formato/versão? {contexto_extra}\n"
        "Considere sites oficiais de imigração/governo, PRADO, EdisonTD, "
        "Keesing, FRONTEX ou notícias confiáveis sobre o lançamento do documento. "
        "Inclua no campo 'fontes' as URLs reais das páginas que você consultou — "
        "isso é obrigatório sempre que 'encontrado' for true."
    )

    resultado = _buscar_web_ia(system=system, pergunta=pergunta)
    if not resultado:
        return None

    parsed = _extrair_json(resultado["texto"])
    if not parsed or not parsed.get("encontrado") or not parsed.get("ano"):
        logger.info(
            "[IA-WEB] %s/%s/%s — busca não encontrou ano conclusivo.",
            country, tipo, subtipo,
        )
        cache[chave] = {
            "ano": None,
            "confianca": None,
            "justificativa": None,
            "citacoes": [],
            "atualizado_em": datetime.now(timezone.utc).isoformat(),
        }
        _save_cache(cache_path, cache)
        return None

    ano = str(parsed["ano"])
    if not re.match(r"^(19|20)\d{2}$", ano):
        logger.warning("[IA-WEB] %s/%s/%s — ano retornado inválido: %s", country, tipo, subtipo, ano)
        return None

    # Citações: mescla as anotações automáticas da API (raramente populadas quando
    # a resposta é forçada em JSON puro) com as URLs que o próprio modelo relatou
    # no campo "fontes" do JSON — este último é a fonte mais confiável na prática.
    fontes_modelo = [f for f in parsed.get("fontes", []) if isinstance(f, str) and f.strip()]
    citacoes = sorted(set(resultado["citacoes"]) | set(fontes_modelo))

    logger.info(
        "[IA-WEB] %s/%s/%s — ano=%s (confiança=%s) via busca na web.",
        country, tipo, subtipo, ano, parsed.get("confianca", "?"),
    )
    entrada = {
        "ano": ano,
        "confianca": parsed.get("confianca", "baixa"),
        "justificativa": parsed.get("justificativa", ""),
        "citacoes": citacoes,
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
    }
    cache[chave] = entrada
    _save_cache(cache_path, cache)
    return entrada


# ─── NÍVEL PAÍS: catálogo de modelos (fallback pro PRADO/EdisonTD) ───────────

@task(name="consultar_pais_ia_web", retries=1, retry_delay_seconds=10)
def consultar_pais_ia_web(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
) -> Dict[str, Any]:
    """
    Terceiro nível de busca pro catálogo de documentos de um país, usado
    quando PRADO e/ou EdisonTD não retornam nenhum documento pra esse país.

    Retorna dict no mesmo formato de `consultar_pais_prado`/`consultar_pais_edisontd`
    (`alpha3`, `documentos`, `total`, `atualizado_em`, `fonte`), pra poder ser
    consumido pelos mesmos relatórios/consumidores já existentes.
    """
    logger = get_run_logger()
    alpha3 = alpha3.upper().strip()
    cache_path = Path(cache_path) if cache_path else PATH_IA_WEB_CACHE
    cache = _load_cache(cache_path)

    if not forcar_atualizacao and alpha3 in cache:
        entrada = cache[alpha3]
        logger.info(
            "[IA-WEB] %s — cache (atualizado em %s): %d doc(s).",
            alpha3, str(entrada.get("atualizado_em", "?"))[:10], len(entrada.get("documentos", [])),
        )
        return entrada

    if not IA_WEB_FALLBACK_ATIVO:
        return {"alpha3": alpha3, "documentos": [], "total": 0, "fonte": "desativado"}

    system = (
        "Você é um pesquisador especializado em documentos de identidade e passaportes ICAO. "
        "Use busca na web. NUNCA invente dados — se não achar fontes confiáveis, retorne lista "
        "vazia. Responda APENAS com um JSON válido, sem markdown, no formato exato: "
        '{"documentos": [{"tipo_desc": "string", "ano_inicio": AAAA ou null, '
        '"ano_fim": AAAA ou null, "url": "string"}], "encontrado": true ou false}'
    )
    pergunta = (
        f"Quais são os modelos de passaporte conhecidos do país de código alpha-3 "
        f"ICAO '{alpha3}', com os respectivos anos de introdução/vigência? "
        "Cite fontes oficiais (imigração, governo) ou catálogos de referência de "
        "documentos de viagem (PRADO, EdisonTD, Keesing, FRONTEX etc)."
    )

    resultado = _buscar_web_ia(system=system, pergunta=pergunta)
    if not resultado:
        return cache.get(alpha3, {"alpha3": alpha3, "documentos": [], "total": 0, "fonte": "nenhuma"})

    parsed = _extrair_json(resultado["texto"])
    documentos: List[Dict[str, Any]] = []
    if parsed and parsed.get("encontrado"):
        for i, d in enumerate(parsed.get("documentos", []), 1):
            documentos.append({
                "codigo":     f"{alpha3}-IA-{i:03d}",
                "tipo_desc":  d.get("tipo_desc", "Passaporte"),
                "ano_inicio": d.get("ano_inicio"),
                "ano_fim":    d.get("ano_fim"),
                "url":        d.get("url", ""),
                "fonte":      "ia_web_search",
            })

    entrada: Dict[str, Any] = {
        "alpha3":        alpha3,
        "documentos":    documentos,
        "total":         len(documentos),
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
        "fonte":         "ia_web_search",
        "citacoes":      resultado["citacoes"],
    }

    cache[alpha3] = entrada
    _save_cache(cache_path, cache)

    logger.info("[IA-WEB] %s — %d documento(s) encontrado(s) via busca web.", alpha3, len(documentos))
    return entrada


# ─── HELPER: aplica o fallback num dict de resultados PRADO/EdisonTD ────────

@task(name="aplicar_fallback_ia_web")
def aplicar_fallback_ia_web(resultados: Dict[str, Any]) -> Dict[str, Any]:
    """
    Recebe um dict `alpha3 → entrada` no formato PRADO/EdisonTD
    (`enriquecer_paises_novos`/`enriquecer_paises_edisontd`) e, para cada
    país sem nenhum documento encontrado, tenta a busca via IA web.

    Só substitui a entrada do país quando a busca web encontra algo;
    preserva a fonte original em `fonte_original` pra auditoria. Não
    modifica países que já tiveram sucesso no PRADO/EdisonTD.
    """
    logger = get_run_logger()

    if not IA_WEB_FALLBACK_ATIVO:
        return resultados

    sem_resultado = [a for a, e in resultados.items() if not e.get("total")]
    if not sem_resultado:
        return resultados

    logger.info(
        "[IA-WEB] %d país(es) sem documentos nas fontes oficiais — tentando busca web: %s",
        len(sem_resultado), sem_resultado,
    )
    for alpha3 in sem_resultado:
        fonte_original = resultados[alpha3].get("fonte", "desconhecida")
        ia_entrada = consultar_pais_ia_web(alpha3=alpha3)
        if ia_entrada.get("total"):
            ia_entrada = dict(ia_entrada)
            ia_entrada["fonte_original"] = fonte_original
            resultados[alpha3] = ia_entrada
            logger.info(
                "[IA-WEB] %s — %d documento(s) recuperado(s) via busca web (fonte original '%s' vazia).",
                alpha3, ia_entrada["total"], fonte_original,
            )
        else:
            logger.info("[IA-WEB] %s — busca web também não encontrou nada.", alpha3)

    return resultados
