@echo off
SET AKP_JIRA_DOMAIN=akiyama-dev-team.atlassian.net
SET AKP_JIRA_EMAIL=maximo.silva@akiyama.com.br
SET AKP_JIRA_TOKEN=ATATT3xFfGF0zQg9eFAFrZnWCNWOcRoTkFkN0tlCwTOfBIoRDnpw2A3rXxhWwBfNpTWBr6S7lrC28b6NEokEvoc4C7IPR7TdfrE7XXacJfQ1PomDdpPvRpEv61P9U8nf81lhcZPJT4JwMk7DvhJtfCnYMC-9syhq6tmU6TPzWsOVfN1qw01Xl3k=74490EEE
SET AKP_JIRA_PROJECT=TP
SET AKP_GENERATOR_DB=%USERPROFILE%\Desktop\Desevolvimento\dpf-database-generator-master\dpf-database-generator\databases\passports.db
SET AKP_MARCAS_UV_DIR=%USERPROFILE%\Desktop\Desevolvimento\dpf-database-generator-master\dpf-database-generator\imgs\marcas_selecionadas_uv_ano
SET AKP_PROJECT_DIR=%USERPROFILE%\akpassfilter
call .venv\Scripts\activate.bat
uvicorn pipeline.api.server:app --host 0.0.0.0 --port 8000
