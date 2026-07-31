"""
Quarentena de artefatos: registro persistente de capturas descartadas.

POR QUE EXISTE
--------------
Até 2026-07 não havia como "jogar fora" um documento ruim de forma efetiva.
Apagar o ZIP local era inútil: a única proteção contra reprocessamento era
"o arquivo já existe no disco" (`oci_tasks._worker_download`), então na
execução seguinte o artefato era baixado de novo do bucket, o rascunho era
regerado igual e um card novo aparecia no Jira. O dev descartava, e o problema
voltava na próxima rodada.

O `status='unusable'` do banco também não servia pra isso: significa
especificamente "sem ano identificado", é revertido automaticamente quando um
ano aparece (`db_tasks.atualizar_anos_ocr`) e continua sendo listado nos gaps
de propósito, pra permitir nova tentativa de busca de ano.

O QUE ESTE MÓDULO FAZ
---------------------
Mantém um JSON (`lists/artefatos_quarentena.json`) com uma entrada por
artefato descartado, contendo o motivo, quem/o que descartou e a data. Esse
registro é consultado em três pontos, pra que o descarte realmente pegue:

  1. `oci_tasks.baixar_artefatos` — não baixa artefato em quarentena.
  2. `db_tasks.pre_filtrar_candidatos_novos` — não entra no lote de análise.
  3. `server.gaps_oracle` — não gera card no Jira.

CHAVE DE IDENTIFICAÇÃO
----------------------
A chave é o NOME do artefato (ex: `AUS_ICAO_Ak_Err_12_1782256359027.zip`), não
o trio (país, tipo, subtipo). Isso é deliberado: uma captura específica pode
estar ruim enquanto outra do MESMO modelo de passaporte está boa — descartar
por (país, tipo, subtipo) cegaria o pipeline para o modelo inteiro, o que é
exatamente o oposto do objetivo (cobertura ampla de países/modelos).

Também guardamos o hash perceptual da camada UV quando disponível, para poder
reconhecer a mesma captura reenviada com outro nome. Hoje isso é só registrado
(auditoria); o bloqueio efetivo é por nome, que é determinístico e não corre
risco de falso positivo.
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set

from pipeline.config import LIST_QUARENTENA

_log = logging.getLogger(__name__)

# Serializa escritas — `baixar_artefatos` roda em várias threads.
_lock = threading.Lock()

MOTIVO_QUALIDADE = "qualidade_insuficiente"
MOTIVO_MANUAL = "descarte_manual"


def _caminho(path: Optional[Path] = None) -> Path:
    return Path(path) if path else LIST_QUARENTENA


def carregar(path: Optional[Path] = None) -> Dict[str, dict]:
    """
    Lê o registro de quarentena. Retorna {nome_artefato: entrada}.

    Arquivo inexistente ou corrompido devolve dict vazio — quarentena
    ilegível nunca deve derrubar o pipeline; no pior caso o artefato é
    reprocessado (comportamento antigo), e o aviso fica no log.
    """
    p = _caminho(path)
    if not p.is_file():
        return {}
    try:
        dados = json.loads(p.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        _log.warning("[QUARENTENA] Registro ilegível, tratado como vazio: %s", exc)
        return {}
    if not isinstance(dados, dict):
        _log.warning("[QUARENTENA] Formato inesperado em %s, tratado como vazio.", p)
        return {}
    return dados


def nomes_em_quarentena(path: Optional[Path] = None) -> Set[str]:
    """Conjunto de nomes-base de artefatos em quarentena (consulta rápida)."""
    return {Path(n).name for n in carregar(path)}


def esta_em_quarentena(nome_artefato: str, path: Optional[Path] = None) -> bool:
    """True se o artefato está descartado. Compara pelo nome-base."""
    return Path(nome_artefato).name in nomes_em_quarentena(path)


def adicionar(
    nome_artefato: str,
    motivo: str,
    detalhes: Optional[List[str]] = None,
    hash_uv: Optional[int] = None,
    origem: str = "pipeline",
    path: Optional[Path] = None,
) -> dict:
    """
    Coloca um artefato em quarentena (idempotente — re-adicionar atualiza a
    entrada e incrementa o contador de ocorrências em vez de duplicar).

    Args:
        nome_artefato: nome do arquivo no bucket (ex: 'AUS_ICAO_Ak_Err_12_1.zip').
        motivo: MOTIVO_QUALIDADE, MOTIVO_MANUAL, ou string livre.
        detalhes: lista de problemas específicos (ex: saída do portão de
                  qualidade), pra explicar o descarte a quem auditar depois.
        hash_uv: hash perceptual da camada UV, se conhecido (só auditoria).
        origem: quem descartou ('pipeline', 'dashboard', e-mail do dev, etc).

    Returns:
        A entrada gravada.
    """
    nome = Path(nome_artefato).name
    agora = datetime.now(timezone.utc).isoformat()

    with _lock:
        registro = carregar(path)
        anterior = registro.get(nome, {})
        entrada = {
            "artefato": nome,
            "motivo": motivo,
            "detalhes": detalhes or anterior.get("detalhes") or [],
            "hash_uv": hash_uv if hash_uv is not None else anterior.get("hash_uv"),
            "origem": origem,
            "primeira_vez_em": anterior.get("primeira_vez_em", agora),
            "atualizado_em": agora,
            "ocorrencias": int(anterior.get("ocorrencias", 0)) + 1,
        }
        registro[nome] = entrada

        p = _caminho(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(
            json.dumps(registro, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )

    _log.info("[QUARENTENA] %s registrado (%s).", nome, motivo)
    return entrada


def remover(nome_artefato: str, path: Optional[Path] = None) -> bool:
    """
    Tira um artefato da quarentena (ex: foi recapturado, ou o descarte foi
    equivocado). Retorna True se havia algo pra remover.
    """
    nome = Path(nome_artefato).name
    with _lock:
        registro = carregar(path)
        if nome not in registro:
            return False
        del registro[nome]
        p = _caminho(path)
        p.write_text(
            json.dumps(registro, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
    _log.info("[QUARENTENA] %s liberado da quarentena.", nome)
    return True


def filtrar(nomes: Iterable[str], path: Optional[Path] = None) -> Dict[str, List[str]]:
    """
    Separa uma lista de nomes de artefatos entre liberados e em quarentena.

    Lê o registro UMA vez — importante quando a lista tem centenas de milhares
    de nomes (o bucket tem ~555 mil artefatos).

    Returns:
        {"liberados": [...], "em_quarentena": [...]}
    """
    bloqueados = nomes_em_quarentena(path)
    liberados: List[str] = []
    em_quarentena: List[str] = []
    for nome in nomes:
        (em_quarentena if Path(nome).name in bloqueados else liberados).append(nome)
    return {"liberados": liberados, "em_quarentena": em_quarentena}
