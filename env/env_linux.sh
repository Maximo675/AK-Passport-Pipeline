#!/bin/bash
# ─────────────────────────────────────────────────────────────────
#  AK Passport Pipeline — Variáveis de ambiente (Linux/macOS)
#  Copie, renomeie para .env.sh e preencha os valores.
#  Execute: source env/env_linux.sh
# ─────────────────────────────────────────────────────────────────

# ── OCI ──────────────────────────────────────────────────────────
export OCI_USER="ocid1.user.oc1..SEU_OCID_AQUI"
export OCI_KEY_FILE="$HOME/.oci/sua_chave.pem"
export OCI_FINGERPRINT="xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx:xx"
export OCI_TENANCY="ocid1.tenancy.oc1..SEU_TENANCY_AQUI"
export OCI_REGION="sa-saopaulo-1"
export OCI_PASSPHRASE=""
export OCI_NAMESPACE="SEU_NAMESPACE_AQUI"
export OCI_BUCKET="akpassbucket"

# ── CAMINHOS LOCAIS ──────────────────────────────────────────────
# Deixe em branco para usar os padrões baseados em $HOME/akpassfilter
export AKP_PROJECT_DIR=""
export AKP_DB_PATH=""
export AKP_LAYERS_JSON=""
export AKP_PAISES_ISO=""
export AKP_SECURITY_MARKS_EXE=""
# Pasta marcas_selecionadas_uv_ano do projeto dpf-database-generator.
# Usada para identificar documentos novos e popular o banco de dados.
# Deixe VAZIO para descoberta automática (procura em projetos irmãos).
# Exemplo: /home/user/projetos/dpf-database-generator/imgs/marcas_selecionadas_uv_ano
export AKP_IMGS_UV_DIR=""

# ── PLANILHA DE PAÍSES ──────────────────────────────────────────
# CSV com coluna 'alpha3' listando as siglas já cadastradas.
# Deixe em branco para usar o padrão: $HOME/akpassfilter/lists/paises_planilha.csv
export AKP_PAISES_PLANILHA=""
# Nome da coluna no CSV (padrão: alpha3)
export AKP_PAISES_COL="alpha3"
# SQLite externo do projeto de treinamento (ex: dpf-database-generator).
# Aponte para o passports.db desse projeto para detectar modelos nao treinados.
# Exemplo: /home/user/projetos/dpf-database-generator/passports.db
export AKP_DB_PAISES_EXT=""
export AKP_DB_PAISES_EXT_TABLE="DOCUMENT_ID"
export AKP_DB_PAISES_EXT_COL="country"
# ── PRADO (Conselho da UE) ────────────────────────────────────
# Cache local dos documentos consultados no PRADO.
# Deixe em branco para usar o padrão: $HOME/akpassfilter/prado_cache.json
export AKP_PRADO_CACHE=""
# true = consulta PRADO automaticamente ao detectar países novos.
# false = desativa. Útil se Playwright não estiver instalado.
export AKP_PRADO_AUTO_ENRIQUECER="true"

# ── EDISONTD (Polícia Nacional Holandesa) ─────────────────────────────
# Fonte de documentos para países NÃO cobertos pelo PRADO (Ásia, África, Oceania, etc.)
# Site: https://www.edisontd.nl
export AKP_EDISON_USER="seu_usuario_aqui"
export AKP_EDISON_PASS="sua_senha_aqui"
# Cache local dos documentos consultados no EdisonTD.
# Deixe em branco para usar o padrão: $HOME/akpassfilter/edison_cache.json
export AKP_EDISON_CACHE=""
# URL de busca por país. Verifique a URL correta no site após login manual.
# {alpha3} será substituído pelo código do país (ex: BRA, ARG).
export AKP_EDISON_SEARCH_URL="https://www.edisontd.nl/documents/?country={alpha3}"

# ── IA WEB (3o nivel - fallback quando PRADO/EdisonTD/OCR nao acham o ano) ────
# Busca real na web via OpenAI Responses API (ferramenta web_search_preview).
# So entra em acao quando PRADO, EdisonTD ou o OCR do proprio arquivo falham.
export AKP_OPENAI_API_KEY=""
export AKP_OPENAI_WEB_SEARCH_MODEL="gpt-4o"
# true = tenta a busca web automaticamente. false = desativa (ex: sem chave ainda).
export AKP_IA_WEB_FALLBACK="true"
# Cache local dos resultados da busca web (padrao: $HOME/akpassfilter/ia_web_cache.json)
export AKP_IA_WEB_CACHE=""

# ── REGIÃO A PROCESSAR ────────────────────────────────────────────────
# Vazio = detecta e processa TODOS os paises encontrados no bucket (modo total).
# Preencha com uma regiao para processar so aquela parte do mundo por execucao:
#   america_do_sul | america_central | america_do_norte | europa | africa | asia | oceania
export AKP_REGIAO=""

echo "[AKP] Variáveis de ambiente carregadas."
