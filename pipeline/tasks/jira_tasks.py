"""
Tasks Jira: consulta de cards existentes, usada para dedup ANTES de baixar
artefatos do OCI e rodar IA — evita reprocessar países que já têm card
aberto aguardando treino.
"""
from __future__ import annotations

import base64
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import List

from prefect import get_run_logger, task


def _jira_cfg() -> tuple[str, str, str, str]:
    return (
        os.environ.get("AKP_JIRA_DOMAIN", "akiyama-dev-team.atlassian.net"),
        os.environ.get("AKP_JIRA_EMAIL", ""),
        os.environ.get("AKP_JIRA_TOKEN", ""),
        os.environ.get("AKP_JIRA_PROJECT", "TP"),
    )


@task(name="buscar_cards_por_pais", retries=2, retry_delay_seconds=5)
def buscar_cards_por_pais(cod: str) -> List[dict]:
    """
    Busca issues no Jira com o código do país no título (prefixo [AK-PASS]).

    Em caso de falha (credenciais ausentes, rede, Jira fora do ar), loga um
    aviso e retorna uma lista vazia — o chamador deve tratar "lista vazia"
    como "não foi possível confirmar", e por segurança NÃO deve excluir o
    país da fila só por causa disso (falha de checagem não pode apagar
    modelo novo silenciosamente).
    """
    logger = get_run_logger()
    jira_domain, jira_email, jira_token, jira_project = _jira_cfg()

    if not jira_email or not jira_token:
        logger.warning(
            "[Jira] Credenciais não configuradas — pulando checagem de dedup para %s.", cod
        )
        return []

    jql = f"project={jira_project}"
    params = urllib.parse.urlencode({
        "currentJQL": jql,
        "query": cod.upper(),
        "showSubTaskParent": "true",
    })
    url = f"https://{jira_domain}/rest/api/3/issue/picker?{params}"
    cred = base64.b64encode(f"{jira_email}:{jira_token}".encode()).decode()
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Basic {cred}", "Accept": "application/json"},
    )

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:  # nosec
            data = json.loads(resp.read())
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning("[Jira] Falha ao consultar cards de %s: %s (seguindo sem excluir o país)", cod, exc)
        return []

    raw_issues: list[dict] = []
    for section in data.get("sections", []):
        raw_issues.extend(section.get("issues", []))

    seen: set[str] = set()
    issues = []
    for i in raw_issues:
        key = i.get("key", "")
        summ = i.get("summaryText", i.get("summary", ""))
        if key not in seen and "[AK-PASS]" in summ.upper() and cod.upper() in summ.upper():
            seen.add(key)
            issues.append({"key": key, "summary": summ})
    return issues
