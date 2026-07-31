r"""
Roda os smoke tests de PRADO/EdisonTD (tests/test_prado_edisontd_smoke.py) e
avisa no Teams se algo quebrar. Pensado pra rodar agendado (Windows Task
Scheduler) numa máquina de dev com o venv completo (Playwright instalado) —
NÃO no servidor de produção, que roda a imagem Docker sem Playwright de
propósito (ver Dockerfile).

Uso:
    python scripts/rodar_smoke_tests_externos.py

Configuração (variáveis de ambiente, mesmas do .env do projeto):
    AKP_TEAMS_WEBHOOK_URL   — webhook do canal Teams pra onde mandar o aviso
                              de falha. Se vazio, só imprime no console.
    AKP_EDISON_USER/PASS    — opcionais; o EdisonTD não exige login de
                              verdade (só um disclaimer com botão "OK",
                              dispensado automaticamente). Só preencha se
                              um dia a página passar a pedir usuário/senha
                              real.

Agendamento (Windows Task Scheduler):
    1. Task Scheduler → Create Task
    2. Trigger: Daily, no horário desejado (ex: 08:00)
    3. Action: Start a program
         Program:   caminho\para\.venv\Scripts\python.exe
         Arguments: scripts\rodar_smoke_tests_externos.py
         Start in:  caminho\para\ak-passport-pipeline
    4. "Run whether user is logged on or not" (pra rodar mesmo sem sessão
       aberta) — exige salvar a senha do usuário na task.

O script sai com código != 0 quando os testes falham, então o Task
Scheduler também registra a execução como "falha" no histórico da tarefa,
além do aviso no Teams.
"""
from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
TEAMS_WEBHOOK_URL = os.environ.get("AKP_TEAMS_WEBHOOK_URL", "").strip()


def _rodar_pytest() -> tuple[int, str]:
    """Executa os smoke tests e retorna (codigo_saida, saida_combinada)."""
    resultado = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "tests/test_prado_edisontd_smoke.py",
            "-v",
            "--tb=short",
        ],
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    saida = resultado.stdout + "\n" + resultado.stderr
    return resultado.returncode, saida


def _notificar_teams(passou: bool, saida: str) -> None:
    if not TEAMS_WEBHOOK_URL:
        print("[AVISO] AKP_TEAMS_WEBHOOK_URL não configurada — aviso só no console.")
        return

    import requests  # já é dependência do projeto (requirements.txt)

    agora = datetime.now().strftime("%d/%m/%Y %H:%M")
    emoji = "✅" if passou else "🔴"
    titulo = f"{emoji} Smoke test PRADO/EdisonTD — {agora}"
    resumo = "Tudo certo, sites e seletores respondendo normal." if passou else (
        "Falhou! PRADO e/ou EdisonTD inacessível, ou os seletores de scraping "
        "provavelmente quebraram (site pode ter mudado o HTML). Ver detalhes "
        "no log completo em anexo/console de quem roda a tarefa agendada."
    )
    # Só os últimos ~1500 caracteres do log, pra não estourar o limite do card.
    trecho_log = saida.strip()[-1500:]

    card = {
        "type": "message",
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "content": {
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                "type": "AdaptiveCard",
                "version": "1.4",
                "body": [
                    {
                        "type": "TextBlock",
                        "text": titulo,
                        "weight": "Bolder",
                        "size": "Large",
                        "wrap": True,
                    },
                    {"type": "TextBlock", "text": resumo, "wrap": True},
                    {
                        "type": "TextBlock",
                        "text": f"```\n{trecho_log}\n```",
                        "wrap": True,
                        "isSubtle": True,
                    },
                ],
            },
        }],
    }

    try:
        requests.post(TEAMS_WEBHOOK_URL, json=card, timeout=10)
    except requests.RequestException as exc:
        print(f"[AVISO] Falha ao enviar notificação pro Teams: {exc}")


def main() -> int:
    codigo, saida = _rodar_pytest()
    print(saida)

    passou = codigo == 0
    _notificar_teams(passou, saida)

    return codigo


if __name__ == "__main__":
    raise SystemExit(main())
