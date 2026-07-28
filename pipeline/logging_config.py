"""
Filtro de ruído dos logs do Prefect.

O motor do Prefect emite, para cada task/subflow, uma linha de encerramento do
tipo ``Finished in state Completed()``. Num pipeline que roda dezenas de países
em paralelo, isso enterra as mensagens do próprio pipeline sem acrescentar
informação nenhuma — quando dá certo, o resumo da task já diz o que aconteceu.

A tentação é subir o ``--log-level`` do Prefect, mas o motor usa o MESMO canal
de log das nossas mensagens (``prefect.task_runs`` / ``prefect.flow_runs``, que
é o que ``get_run_logger()`` devolve), então subir o nível esconderia os nossos
INFO junto. Por isso aqui a filtragem é por padrão de mensagem, com três
travas de segurança:

1. **Nada acima de INFO é filtrado.** WARNING, ERROR e CRITICAL sempre passam,
   aconteça o que acontecer com os padrões abaixo.
2. **Só estados de sucesso.** ``Completed`` e ``Cached`` entram na lista;
   ``Failed``, ``Crashed``, ``TimedOut``, ``AwaitingRetry`` e companhia ficam de
   fora de propósito — é exatamente o que precisamos enxergar.
3. **Só no console.** O filtro é anexado ao handler de console, não ao logger.
   O ``APILogHandler`` continua recebendo tudo, então o histórico completo
   segue íntegro na UI do Prefect, mesmo o que sumiu do terminal.

Detalhe da montagem (conferido no ``prefect/logging/logging.yml`` da 3.7.1):
``prefect.task_runs`` e ``prefect.flow_runs`` têm APENAS o handler ``api``; o
que imprime no terminal é o handler ``console`` do logger **raiz**, alcançado
por propagação. Por isso o filtro é anexado à raiz — anexar no logger
``prefect`` não teria efeito nenhum, porque ele não tem handler próprio.

Desligue com ``AKP_LOG_SILENCIAR_PREFECT=false`` quando estiver depurando o
próprio motor de orquestração.
"""
from __future__ import annotations

import logging
import os
import re

# ─── PADRÕES DE RUÍDO ─────────────────────────────────────────────────────────

# Encerramento bem-sucedido de task/flow. `Cached` também é sucesso (a task nem
# chegou a rodar, reaproveitou resultado anterior).
RUIDO_ESTADO_SUCESSO = re.compile(r"^Finished in state (Completed|Cached)\b")

# Linhas de ciclo de vida: criação/agendamento de runs. Fica DESLIGADO por
# padrão — some bastante coisa de uma vez e, em pipeline paralelo, essas linhas
# ainda ajudam a entender a ordem em que as coisas dispararam.
RUIDO_CICLO_VIDA = re.compile(
    r"^(Created task run |Created subflow run |Beginning flow run |Executing .+ immediately\.\.\.)"
)

# Marca no handler para não empilhar o mesmo filtro em execuções repetidas
# (`silenciar_ruido_prefect` é chamada no início de cada flow).
_FLAG_APLICADO = "_akp_filtro_ruido_prefect"


class FiltroRuidoPrefect(logging.Filter):
    """
    Descarta as linhas de sucesso do motor do Prefect, preservando tudo que
    seja WARNING ou pior e todas as mensagens do próprio pipeline.
    """

    def __init__(self, incluir_ciclo_vida: bool = False) -> None:
        super().__init__()
        self.incluir_ciclo_vida = incluir_ciclo_vida

    def filter(self, record: logging.LogRecord) -> bool:  # noqa: A003
        # Trava 1: problema nunca é escondido.
        if record.levelno > logging.INFO:
            return True

        try:
            msg = record.getMessage()
        except Exception:
            # Se nem dá pra formatar a mensagem, deixa passar — melhor um log
            # feio do que um log perdido.
            return True

        # Trava 2: só estados de sucesso.
        if RUIDO_ESTADO_SUCESSO.match(msg):
            return False

        if self.incluir_ciclo_vida and RUIDO_CICLO_VIDA.match(msg):
            return False

        return True


def _ativo_por_env(nome: str, padrao: str) -> bool:
    return os.environ.get(nome, padrao).strip().lower() in {"1", "true", "yes", "on"}


def silenciar_ruido_prefect(
    ativo: bool | None = None,
    incluir_ciclo_vida: bool | None = None,
) -> int:
    """
    Anexa o filtro aos handlers de console.

    Precisa ser chamada DEPOIS que o Prefect montou o logging (na prática:
    dentro do corpo do flow, não no import do módulo) — antes disso o handler
    de console ainda não existe e não há nada em que anexar.

    Idempotente: chamar várias vezes não duplica o filtro.

    Returns:
        Quantidade de handlers em que o filtro foi anexado nesta chamada
        (0 = já estava aplicado, desligado por env, ou logging ainda não montado).
    """
    if ativo is None:
        ativo = _ativo_por_env("AKP_LOG_SILENCIAR_PREFECT", "true")
    if not ativo:
        return 0

    if incluir_ciclo_vida is None:
        incluir_ciclo_vida = _ativo_por_env("AKP_LOG_SILENCIAR_PREFECT_CICLO_VIDA", "false")

    filtro = FiltroRuidoPrefect(incluir_ciclo_vida=incluir_ciclo_vida)
    aplicados = 0

    # A raiz é onde mora o handler `console` (ver docstring do módulo). O
    # logger `prefect` entra junto só por segurança, caso alguma configuração
    # custom (PREFECT_LOGGING_SETTINGS_PATH) mova o console pra lá.
    for nome_logger in ("", "prefect"):
        for handler in logging.getLogger(nome_logger).handlers:
            # Trava 3: só console. `APILogHandler` não é StreamHandler, então
            # continua recebendo tudo e a UI do Prefect segue completa.
            if not isinstance(handler, logging.StreamHandler):
                continue
            if getattr(handler, _FLAG_APLICADO, False):
                continue
            handler.addFilter(filtro)
            setattr(handler, _FLAG_APLICADO, True)
            aplicados += 1

    return aplicados
