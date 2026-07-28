@echo off
REM ─────────────────────────────────────────────────────────────────
REM  AK Passport Pipeline — Variáveis de ambiente (Windows)
REM  Copie este arquivo, renomeie para .env.bat e preencha os valores.
REM  Execute: call env\env_windows.bat
REM ─────────────────────────────────────────────────────────────────

REM ── OCI ──────────────────────────────────────────────────────────
SET OCI_USER=ocid1.user.oc1..aaaaaaaaoanze3jvigm47osmymsp7sf3lbrkzkndcql2ms7vfvkppuuidbba
SET OCI_KEY_FILE=C:\PROMASP\Akiyama\AkiyamaID\AK-WS\devops-keys.pem
SET OCI_FINGERPRINT=42:39:4b:e8:a5:d6:06:e2:a0:ad:44:57:42:74:67:f8
SET OCI_TENANCY=ocid1.tenancy.oc1..aaaaaaaajbt4w7r5qiyu7ux6nvgbkegzkt5xllrxvrvxravicbgkczos3xua
SET OCI_REGION=sa-saopaulo-1
SET OCI_PASSPHRASE=akiyama-root
SET OCI_NAMESPACE=grddgaivgfyk
SET OCI_BUCKET=akpassbucket

REM ── CAMINHOS LOCAIS ──────────────────────────────────────────────
REM  Deixe em branco para usar o padrão: %USERPROFILE%\akpassfilter
SET AKP_PROJECT_DIR=
SET AKP_DB_PATH=
SET AKP_LAYERS_JSON=
SET AKP_PAISES_ISO=
SET AKP_SECURITY_MARKS_EXE=

REM ── BANCO DO GENERATOR (dpf-database-generator) ──────────────────
SET AKP_GENERATOR_DB=%USERPROFILE%\Desktop\Desevolvimento\dpf-database-generator-master\dpf-database-generator\databases\passports.dbREM  Pasta marcas_selecionadas_uv_ano do projeto dpf-database-generator.
REM  Usada para identificar documentos novos e popular o banco de dados.
REM  Deixe VAZIO para descoberta automatica (procura em projetos irmaos).
REM  Exemplo: C:\projetos\dpf-database-generator\imgs\marcas_selecionadas_uv_ano
SET AKP_IMGS_UV_DIR=
REM ── PLANILHA DE PAÍSES ──────────────────────────────────────────
REM  CSV com coluna 'alpha3' listando as siglas já cadastradas.
REM  Deixe em branco para usar o padrão: %USERPROFILE%\akpassfilter\lists\paises_planilha.csv
SET AKP_PAISES_PLANILHA=
REM  Nome da coluna no CSV (padrão: alpha3)
SET AKP_PAISES_COL=alpha3
REM  SQLite externo do projeto de treinamento (ex: dpf-database-generator).
REM  Aponte para o passports.db desse projeto para detectar modelos nao treinados.
REM  Exemplo: C:\projetos\dpf-database-generator\passports.db
SET AKP_DB_PAISES_EXT=C:\projetos\dpf-database-generator\passports.db
SET AKP_DB_PAISES_EXT_TABLE=DOCUMENT_ID
SET AKP_DB_PAISES_EXT_COL=country

REM ── PRADO (Conselho da UE) ────────────────────────────────────
REM  Cache local dos documentos consultados no PRADO.
REM  Deixe em branco para usar o padrão: %USERPROFILE%\akpassfilter\prado_cache.json
SET AKP_PRADO_CACHE=
REM  true = consulta PRADO automaticamente ao detectar países novos.
REM  false = desativa. Útil se Playwright não estiver instalado.
SET AKP_PRADO_AUTO_ENRIQUECER=true

REM ── EDISONTD (Polícia Nacional Holandesa) ───────────────────────
REM  Fonte de documentos para países NÃO cobertos pelo PRADO (Ásia, África, Oceania, etc.)
REM  Site: https://www.edisontd.nl
SET AKP_EDISON_USER=seu_usuario_aqui
SET AKP_EDISON_PASS=sua_senha_aqui
REM  Cache local dos documentos consultados no EdisonTD.
REM  Deixe em branco para usar o padrão: %USERPROFILE%\akpassfilter\edison_cache.json
SET AKP_EDISON_CACHE=
REM  URL de busca por país. Verifique a URL correta no site após login manual.
REM  {alpha3} será substituído pelo código do país (ex: BRA, ARG).
SET AKP_EDISON_SEARCH_URL=https://www.edisontd.nl/document-type-browser

REM ── IA WEB (3o nivel - fallback quando PRADO/EdisonTD/OCR nao acham o ano) ──
REM  Busca real na web via OpenAI Responses API (ferramenta web_search_preview).
REM  So entra em acao quando PRADO, EdisonTD ou o OCR do proprio arquivo falham.
SET AKP_OPENAI_API_KEY=
SET AKP_OPENAI_WEB_SEARCH_MODEL=gpt-4o
REM  true = tenta a busca web automaticamente. false = desativa (ex: sem chave ainda).
SET AKP_IA_WEB_FALLBACK=true
REM  Cache local dos resultados da busca web (padrao: %USERPROFILE%\akpassfilter\ia_web_cache.json)
SET AKP_IA_WEB_CACHE=

REM ── REGIÃO A PROCESSAR ──────────────────────────────────────────
REM  Vazio = detecta e processa TODOS os paises encontrados no bucket (modo total).
REM  Preencha com uma regiao para processar so aquela parte do mundo por execucao:
REM    america_do_sul | america_central | america_do_norte | europa | africa | asia | oceania
SET AKP_REGIAO=africa

ECHO [AKP] Variaveis de ambiente carregadas.
