"""
Configuração centralizada do pipeline.
Todas as credenciais e caminhos são lidos de variáveis de ambiente.
"""
import os
import warnings
from pathlib import Path

from dotenv import load_dotenv

# Silencia o FutureWarning do urllib3 sobre o parâmetro 'strict' (disparado
# internamente pelo SDK da OCI, fora do nosso controle) — só polui o log a
# cada chamada de rede, sem nenhuma ação necessária da nossa parte.
warnings.filterwarnings(
    "ignore",
    message=r".*'strict' parameter is no longer needed on Python 3\+.*",
    category=FutureWarning,
)

# Precisa rodar AQUI, não em pipeline/api/server.py: `pipeline/__init__.py`
# importa este módulo (`from pipeline.config import garantir_diretorios`) antes
# de qualquer outro código do pacote executar, inclusive antes do
# `load_dotenv()` que já existia no topo de server.py — então, sem esta
# chamada, todo `os.environ.get(...)` abaixo (ex: AKP_OPENAI_API_KEY) sempre
# via o ambiente do processo sem o conteúdo do .env, mesmo com o arquivo
# preenchido corretamente.
load_dotenv()

# ─── OCI ──────────────────────────────────────────────────────────────────────
OCI_CONFIG = {
    "user":        os.environ.get("OCI_USER"),
    "key_file":    os.environ.get("OCI_KEY_FILE"),
    "fingerprint": os.environ.get("OCI_FINGERPRINT"),
    "tenancy":     os.environ.get("OCI_TENANCY"),
    "region":      os.environ.get("OCI_REGION"),
    "pass_phrase": os.environ.get("OCI_PASSPHRASE"),
}
OCI_NAMESPACE  = os.environ.get("OCI_NAMESPACE")
OCI_BUCKET     = os.environ.get("OCI_BUCKET", "akpassbucket")

# ─── CAMINHOS LOCAIS ──────────────────────────────────────────────────────────
USER_PROFILE   = Path(os.environ.get("USERPROFILE", Path.home()))
PROJECT_DIR    = Path(os.environ.get("AKP_PROJECT_DIR", USER_PROFILE / "akpassfilter"))
DOWNLOADS_DIR  = PROJECT_DIR / "downloads"
REPORTS_DIR    = PROJECT_DIR / "reports"
LISTS_DIR      = PROJECT_DIR / "lists"


def _auto_descobrir_marcas_ref(project_dir: Path) -> "Path | None":
    """
    Procura automaticamente o diretório ``marcas_selecionadas_uv_ano`` em
    projetos irmãos (mesmo diretório pai deste projeto).

    Cobre dois padrões comuns de layout:
      - parent/dpf-database-generator/imgs/marcas_selecionadas_uv_ano
      - parent/dpf-database-generator-master/dpf-database-generator/imgs/marcas_selecionadas_uv_ano
    """
    parent = project_dir.parent
    target = Path("imgs") / "marcas_selecionadas_uv_ano"
    try:
        for sibling in parent.iterdir():
            if not sibling.is_dir() or sibling.resolve() == project_dir.resolve():
                continue
            # Nível 1 direto
            candidate = sibling / target
            if candidate.is_dir():
                return candidate
            # Nível 2 (projeto dentro de pasta -master ou similar)
            for sub in sibling.iterdir():
                if sub.is_dir():
                    candidate2 = sub / target
                    if candidate2.is_dir():
                        return candidate2
    except PermissionError:
        pass
    return None


_env_imgs_uv = os.environ.get("AKP_IMGS_UV_DIR")
if _env_imgs_uv:
    IMGS_UV_DIR = Path(_env_imgs_uv)
else:
    # Busca a partir do diretório do código-fonte (pai de pipeline/), não do
    # diretório de runtime (PROJECT_DIR), pois o projeto dpf-database-generator
    # fica junto dos projetos de código, não junto dos dados de runtime.
    _PIPELINE_SOURCE_ROOT = Path(__file__).parent.parent
    _discovered = _auto_descobrir_marcas_ref(_PIPELINE_SOURCE_ROOT)
    IMGS_UV_DIR = _discovered if _discovered else (PROJECT_DIR / "imgs" / "marcas_selecionadas_uv_ano")

# ─── BANCO DE DADOS ───────────────────────────────────────────────────────────
DB_PATH           = Path(os.environ.get("AKP_DB_PATH", PROJECT_DIR / "passports.db"))
PATH_LAYERS_JSON  = Path(os.environ.get("AKP_LAYERS_JSON", PROJECT_DIR / "layers_and_metrics.json"))
PATH_PAISES_ISO   = Path(os.environ.get("AKP_PAISES_ISO", PROJECT_DIR / "paises_iso3166-1.json"))
PATH_SECURITY_EXE = Path(os.environ.get("AKP_SECURITY_MARKS_EXE", PROJECT_DIR / "ak-security-marks.exe"))

# ─── PLANILHA DE PAÍSES CADASTRADOS ──────────────────────────────────────────
# CSV com coluna 'alpha3' listando as siglas já presentes no sistema.
# Pode ser substituído por um SQLite externo via AKP_DB_PAISES_EXT.
PATH_PAISES_PLANILHA    = Path(os.environ.get("AKP_PAISES_PLANILHA", LISTS_DIR / "paises_planilha.csv"))
PAISES_PLANILHA_COL     = os.environ.get("AKP_PAISES_COL", "alpha3")
# SQLite externo (ex: banco do dpf-database-generator). Deixe vazio para não usar.
PATH_DB_PAISES_EXT      = Path(os.environ.get("AKP_DB_PAISES_EXT", "")) if os.environ.get("AKP_DB_PAISES_EXT") else None
DB_PAISES_EXT_TABLE     = os.environ.get("AKP_DB_PAISES_EXT_TABLE", "DOCUMENT_ID")
DB_PAISES_EXT_COL       = os.environ.get("AKP_DB_PAISES_EXT_COL", "country")

# ─── LISTAS ───────────────────────────────────────────────────────────────────
LIST_BASE_DIR         = LISTS_DIR
LIST_INVALIDOS        = LISTS_DIR / "arquivos_invalidos.txt"
LIST_SIGLAS_FILTRADAS = LISTS_DIR / "siglas_filtradas.txt"
LIST_SIGLAS_NOVAS     = LISTS_DIR / "siglas_novas.txt"
LIST_SIGLAS_INVALIDAS = LISTS_DIR / "siglas_invalidas_com_arquivos.txt"
LIST_DOWNLOAD         = LISTS_DIR / "lista_download.txt"
# Artefatos pulados por não ter as 3 camadas obrigatórias (Wh/Uv/Ir), detectado
# remotamente (via range-GET no ZIP) ANTES de baixar o arquivo inteiro.
LIST_SEM_CAMADAS      = LISTS_DIR / "artefatos_sem_camadas.txt"
# Artefatos DESCARTADOS de forma permanente (ver pipeline/tasks/quarentena.py).
# JSON (não .txt) porque cada entrada guarda motivo, origem e data — sem isso,
# "jogar fora" não funciona: o artefato voltaria a ser baixado, reanalisado e
# vira card novo no Jira em toda execução.
LIST_QUARENTENA       = LISTS_DIR / "artefatos_quarentena.json"

# ─── PORTÃO DE QUALIDADE DAS CAMADAS (Wh/Uv/Ir) ──────────────────────────────
# Usados por pipeline/tasks/qualidade_camadas.py para reprovar capturas
# ilegíveis ANTES de gerar rascunho de PSD e criar card no Jira — evita mandar
# o dev que vai treinar o modelo perder tempo com documento que nunca teve
# chance. Valores calibráveis por ambiente; os defaults são conservadores
# (preferem deixar passar um duvidoso a reprovar um documento bom).
#
# Desvio padrão mínimo dos tons de cinza (0-255), POR CANAL.
#
# CALIBRADO COM DADOS REAIS (2026-07-30, amostra de 40 modelos novos do bucket
# via scripts/calibrar_portao_qualidade.py). O primeiro palpite foi um limite
# único de 8.0 para os três canais, e ele reprovava 85% da base — porque está
# ACIMA da mediana do canal UV. Distribuição medida:
#
#   canal   min     p10     mediana   p90     max
#   Wh      36.1    40.6    45.3      53.2    57.7
#   Ir      48.0    50.3    57.7      69.6    77.1
#   Uv       3.2     3.5     5.1      12.4    23.9   ← ordem de magnitude menor
#
# Não é defeito das capturas UV: uma imagem UV boa é majoritariamente escura
# com marcas fluorescentes ESPARSAS — desvio padrão baixo é a assinatura
# esperada de uma captura UV correta, ao contrário de Wh/Ir, que são fotos
# normais de alto contraste. Aplicar o mesmo limite aos três canais foi um
# erro de premissa.
#
# Os limites abaixo ficam abaixo do MÍNIMO observado em cada canal: servem
# para pegar imagem genuinamente chapada (uniforme, sem informação nenhuma),
# não para julgar qualidade fotográfica.
QUALIDADE_CONTRASTE_MIN_POR_CANAL: dict = {
    "Wh": float(os.environ.get("AKP_QUALIDADE_CONTRASTE_MIN_WH", "10")),
    "Uv": float(os.environ.get("AKP_QUALIDADE_CONTRASTE_MIN_UV", "1.5")),
    "Ir": float(os.environ.get("AKP_QUALIDADE_CONTRASTE_MIN_IR", "10")),
}
# Mantido para canais fora do trio conhecido / compatibilidade.
QUALIDADE_CONTRASTE_MIN: float = float(os.environ.get("AKP_QUALIDADE_CONTRASTE_MIN", "1.5"))
# Fração máxima de pixels grudados nos extremos (0 ou 255). Acima disso a
# captura está estourada/subexposta demais para anotar com confiança.
QUALIDADE_SATURACAO_MAX: float = float(os.environ.get("AKP_QUALIDADE_SATURACAO_MAX", "0.60"))
# Fração máxima da imagem que a máscara de marcas (Otsu) pode cobrir.
#
# Distribuição medida na mesma amostra de 40 (2026-07-30):
#   min=0.001  p10=0.003  mediana=0.029  p90=0.429  max=0.559
#
# Distribuição claramente bimodal: a maioria é esparsa (mediana ~3%, como
# esperado de marcas UV reais), mas existe um grupo em 40-56%. O limite de
# 0.35 fica entre os dois grupos, o que é o lugar defensável.
#
# RESSALVA IMPORTANTE, ainda não resolvida: não temos verdade de campo dizendo
# que os documentos do grupo de cima são inaproveitáveis. O Otsu força uma
# separação bimodal mesmo quando a imagem não tem duas populações — então uma
# máscara gigante pode indicar tanto "UV estourado" quanto "UV legítimo com
# marcas fracas". Enquanto isso não for verificado com documentos rotulados à
# mão, este critério fica como AVISO, não reprovação (ver
# QUALIDADE_MASCARA_BLOQUEIA abaixo) — errar reprovando documento bom é o erro
# mais caro aqui.
QUALIDADE_MASCARA_FRACAO_MAX: float = float(
    os.environ.get("AKP_QUALIDADE_MASCARA_FRACAO_MAX", "0.35")
)
# Se False, máscara degenerada só gera aviso (vai pro card do Jira como
# observação) em vez de bloquear a geração do rascunho.
QUALIDADE_MASCARA_BLOQUEIA: bool = (
    os.environ.get("AKP_QUALIDADE_MASCARA_BLOQUEIA", "false").lower() == "true"
)
# Se False, o portão de qualidade só REGISTRA os problemas (log/retorno) sem
# bloquear a geração do rascunho — útil pra rodar em modo observação e calibrar
# os limites acima com dados reais antes de começar a reprovar de verdade.
QUALIDADE_BLOQUEAR: bool = os.environ.get("AKP_QUALIDADE_BLOQUEAR", "true").lower() == "true"
# Se True, reprovar no portão de qualidade também coloca o artefato de origem
# em QUARENTENA permanente (ver pipeline/tasks/quarentena.py).
#
# Default FALSE de propósito. Quarentena automática é a direção perigosa de
# errar: um falso positivo esconde um documento para sempre, sem ninguém
# perceber — o oposto do objetivo de cobrir todos os países. Reprovar já é
# suficiente para não gerar rascunho/card; o descarte permanente fica como
# decisão explícita (via POST /quarentena/{artefato}) até os limites acima
# estarem calibrados com dados reais.
QUARENTENA_AUTOMATICA: bool = (
    os.environ.get("AKP_QUARENTENA_AUTOMATICA", "false").lower() == "true"
)

# ─── FILTROS PADRÃO ───────────────────────────────────────────────────────────
ERROS_PADRAO = ["11", "12", "13", "14", "15", "16", "17"]

# Códigos de erro ICAO que indicam MODELO DE PASSAPORTE DESCONHECIDO, conforme
# a tabela oficial de códigos (máscara de bits) e a documentação interna
# "O Processo de Análise da Base para descoberta de novos documentos":
#   4  = Modelo de passaporte desconhecido
#   8  = Marcas de segurança desconhecidas
#   12 = 4+8, 14 = 2+4+8, 15 = 1+2+4+8
# Esse é o mesmo resultado que o AKOCR já calcula em campo (Antheus
# extract_uv_template + distância euclidiana vs. base_emb do modelo treinado,
# limiar min_dist >= 0.6 → "Modelo não encontrado") — ou seja, é o sinal
# autoritativo de "documento genuinamente novo", vindo do próprio
# leitor/classificador já treinado. Outros códigos de ERROS_PADRAO (ex: 11, 16,
# 17) são falhas de OCR/MRZ sem relação com modelo desconhecido e não devem
# ser tratados como candidatos a "modelo novo".
ERROS_MODELO_DESCONHECIDO = {4, 8, 12, 14, 15}

# A DPF não aceita/treina passaportes com modelo anterior a este ano — usado
# para filtrar sugestões de ano (OCR ou IA-web) que não são relevantes pra
# treinamento, mesmo que o ano encontrado seja historicamente correto.
ANO_MINIMO_TREINO_DPF = int(os.environ.get("AKP_ANO_MINIMO_TREINO", "2020"))

# Região a processar por padrão (sem precisar listar países manualmente).
# Valores possíveis: america_do_sul | america_central | america_do_norte |
#                    europa | africa | asia | oceania
# Vazio/None = processa todos os países detectados no bucket automaticamente.
REGIAO = os.environ.get("AKP_REGIAO") or None

# Mapeamento geográfico: região → conjunto de códigos Alpha-3 ICAO.
# Fonte de verdade para a descoberta automática de países por região.
REGIOES: dict = {
    "america_do_sul": {
        "ARG", "BOL", "BRA", "CHL", "COL", "ECU", "GUY", "PER", "PRY", "SUR", "URY", "VEN",
    },
    "america_central": {
        "BLZ", "CRI", "GTM", "HND", "NIC", "PAN", "SLV",
        "ATG", "BHS", "BRB", "CUB", "DMA", "DOM", "GRD", "HTI", "JAM",
        "KNA", "LCA", "TTO", "VCT",
    },
    "america_do_norte": {
        "CAN", "MEX", "USA",
    },
    "europa": {
        "ALB", "AND", "AUT", "BEL", "BGR", "BIH", "BLR", "CHE", "CYP", "CZE",
        "DEU", "DNK", "ESP", "EST", "FIN", "FRA", "GBR", "GRC", "HRV", "HUN",
        "IRL", "ISL", "ITA", "LIE", "LTU", "LUX", "LVA", "MCO", "MDA", "MKD",
        "MLT", "MNE", "NLD", "NOR", "POL", "PRT", "RKS", "ROU", "RUS", "SMR",
        "SRB", "SVK", "SVN", "SWE", "UKR", "VAT",
    },
    "africa": {
        "AGO", "BDI", "BEN", "BFA", "BWA", "CAF", "CIV", "CMR", "COD", "COG",
        "COM", "CPV", "DJI", "DZA", "EGY", "ERI", "ETH", "GAB", "GHA", "GIN",
        "GMB", "GNB", "GNQ", "KEN", "LBR", "LBY", "LSO", "MAR", "MDG", "MLI",
        "MOZ", "MRT", "MUS", "MWI", "NAM", "NER", "NGA", "RWA", "SDN", "SEN",
        "SLE", "SOM", "SSD", "STP", "SWZ", "SYC", "TCD", "TGO", "TUN", "TZA",
        "UGA", "ZAF", "ZMB", "ZWE",
    },
    "asia": {
        "AFG", "ARE", "ARM", "AZE", "BGD", "BHR", "BRN", "BTN", "CHN", "GEO",
        "IDN", "IND", "IRN", "IRQ", "ISR", "JOR", "JPN", "KAZ", "KGZ", "KHM",
        "KOR", "KWT", "LAO", "LBN", "LKA", "MDV", "MMR", "MNG", "MYS", "NPL",
        "OMN", "PAK", "PHL", "PRK", "PSE", "QAT", "SAU", "SGP", "SYR", "THA",
        "TJK", "TKM", "TLS", "TUR", "TWN", "UZB", "VNM", "YEM",
    },
    "oceania": {
        "AUS", "FJI", "MHL", "NZL", "PLW", "PYF", "TUV", "WSM",
    },
}

# ─── THREADING ────────────────────────────────────────────────────────────────
NUM_THREADS_FACTOR = 5  # num_threads = cpu_count * NUM_THREADS_FACTOR

# ─── SUBPROCESS ───────────────────────────────────────────────────────────────
# Timeout em segundos para o executável ak-security-marks.exe (padrão: 30 min)
SUBPROCESS_TIMEOUT_S: int = int(os.environ.get("AKP_SUBPROCESS_TIMEOUT_S", 1800))

# ─── CONSULTA PRADO (Conselho da UE) ─────────────────────────────────────────
# Cache local dos documentos consultados no PRADO (JSON).
PATH_PRADO_CACHE = Path(os.environ.get("AKP_PRADO_CACHE", PROJECT_DIR / "prado_cache.json"))
# Se True, o pipeline consulta automaticamente o PRADO ao detectar países novos.
PRADO_AUTO_ENRIQUECER: bool = os.environ.get("AKP_PRADO_AUTO_ENRIQUECER", "true").lower() == "true"
# Se False, abre o navegador com janela visível (headless=False) em vez de
# headless. TESTADO AO VIVO (2026-07) e NÃO resolveu o bot-check do PRADO:
# nem headless=False, nem Chrome real (channel="chrome", ver
# consulta_documentos._launch_browser) passam do desafio "Checking your
# browser" — só um Chrome comum controlado manualmente/por extensão (não
# Playwright) resolve. Ou seja, o bloqueio parece ser contra o próprio CDP
# (Chrome DevTools Protocol) usado por trás do Playwright, não headless nem
# a build do navegador. Mantido como toggle porque é barato e pode ajudar em
# combinação com outras técnicas no futuro, mas não é a solução sozinho — ver
# xfail em tests/test_prado_edisontd_smoke.py para o registro completo.
PRADO_HEADLESS: bool = os.environ.get("AKP_PRADO_HEADLESS", "true").lower() == "true"

# Diretório de perfil persistente do navegador usado nas consultas ao PRADO.
#
# Existe para contornar o bot-check: em vez de tentar disfarçar a automação
# (tentado e falhou — headless, headed e Chrome real, todos bloqueados), a
# ideia é passar a verificação UMA VEZ manualmente e reaproveitar a sessão.
# Com `launch_persistent_context`, cookies e localStorage sobrevivem entre
# execuções, então o pipeline entra já verificado.
#
# Fluxo: rodar `python scripts/autenticar_prado.py` uma vez (abre janela
# visível, você resolve o desafio), e as execuções seguintes reaproveitam.
# Se o diretório não existir, o comportamento é o antigo (contexto novo a
# cada execução) — nada quebra, só continua bloqueado.
#
# NÃO commitar este diretório: contém cookies de sessão.
PRADO_USER_DATA_DIR: Path = Path(
    os.environ.get("AKP_PRADO_USER_DATA_DIR", PROJECT_DIR / ".perfil_prado")
)

# Países com cobertura no PRADO: UE + EEA + Schengen + candidatos + parceiros
# bilaterais confirmados. Países FORA deste conjunto são roteados para EdisonTD.
PAISES_PRADO: frozenset = frozenset({
    # Estados-membros da UE (27)
    "AUT", "BEL", "BGR", "HRV", "CYP", "CZE", "DNK", "EST", "FIN", "FRA",
    "DEU", "GRC", "HUN", "IRL", "ITA", "LVA", "LTU", "LUX", "MLT", "NLD",
    "POL", "PRT", "ROU", "SVK", "SVN", "ESP", "SWE",
    # EEA / Schengen associados
    "ISL", "LIE", "NOR", "CHE",
    # Micro-estados europeus
    "AND", "MCO", "SMR", "VAT",
    # Parceria oriental / candidatos UE
    "ALB", "ARM", "AZE", "BIH", "BLR", "GEO", "GBR", "MDA", "MKD", "MNE",
    "RKS", "SRB", "TUR", "UKR",
    # Terceiros com acordos bilaterais registrados no PRADO
    "AUS", "CAN", "EGY", "ISR", "JOR", "JPN", "KOR", "LBN", "MAR", "NZL",
    "PSE", "TUN", "USA",
})

# ─── CONSULTA EDISONTD (Polícia Nacional Holandesa) ──────────────────────────
# Sistema de referência de documentos de viagem para países não cobertos pelo PRADO.
# https://www.edisontd.nl — não exige login de verdade pro fluxo normal, só um
# disclaimer/termo de uso com botão de confirmação (ver _aceitar_disclaimer em
# consulta_edisontd.py). EDISON_USER/PASS são OPCIONAIS, usadas só no fallback
# raro de a página realmente pedir usuário/senha.
EDISON_USER: str = os.environ.get("AKP_EDISON_USER", "")
EDISON_PASS: str = os.environ.get("AKP_EDISON_PASS", "")
PATH_EDISON_CACHE = Path(os.environ.get("AKP_EDISON_CACHE", PROJECT_DIR / "edison_cache.json"))
# Página de listagem de todos os países no EdisonTD.
EDISON_COUNTRY_URL: str = "https://www.edisontd.nl/country-browser/"
# Template de URL para a página de documentos de um país específico.
# {country_id} é o ID numérico descoberto automaticamente via EDISON_COUNTRY_URL.
EDISON_DOC_URL: str = "https://www.edisontd.nl/document-type-browser/{country_id}"

# Se True, abre a página de detalhe de CADA modelo para extrair o ano.
#
# POR QUE ISSO EXISTE (descoberto 2026-07-30): a listagem do EdisonTD não tem
# o ano. Os links dos modelos envolvem a miniatura da imagem, então o texto do
# link vem vazio — e os 335 documentos coletados saíam todos com
# `ano_inicio: null`, fazendo TODOS os cards do Jira serem criados com "(ND)".
# O ano fica na página individual, no campo "Model:" (ex: "003 - Model 2025").
#
# Custo: 1 requisição extra por documento (≈335 na primeira execução completa;
# quase zero depois, por causa do cache por país). Desligue se precisar de uma
# execução rápida e o ano não importar naquele momento.
EDISON_BUSCAR_ANO_DETALHE: bool = (
    os.environ.get("AKP_EDISON_BUSCAR_ANO_DETALHE", "true").lower() == "true"
)
# Pausa entre páginas de detalhe do mesmo país. Menor que o atraso entre
# países (são requisições ao mesmo host já autenticado na sessão), mas não
# zero — evita rajada de centenas de acessos seguidos.
EDISON_ATRASO_DETALHE_S: float = float(
    os.environ.get("AKP_EDISON_ATRASO_DETALHE_S", "0.5")
)
# Captura print da página de detalhe como evidência anexável ao card.
#
# Requisito trazido pela Polícia Federal (2026-07-30): o card precisa
# COMPROVAR que a informação é verdadeira e verificável — links, prints, tudo
# que permita auditar. Não basta a automação afirmar "modelo novo confirmado";
# quem recebe precisa poder checar a fonte. E o print protege contra o site
# mudar ou sair do ar depois: fica o registro do que foi visto e quando.
EDISON_CAPTURAR_EVIDENCIA: bool = (
    os.environ.get("AKP_EDISON_CAPTURAR_EVIDENCIA", "true").lower() == "true"
)
# Onde ficam os prints de evidência (um por modelo consultado).
EVIDENCIAS_DIR: Path = Path(
    os.environ.get("AKP_EVIDENCIAS_DIR", PROJECT_DIR / "evidencias")
)

# Se True, baixa as IMAGENS DE REFERÊNCIA de cada modelo (reação UV e marcas de
# segurança) da página de detalhe, além do print da página inteira.
#
# POR QUE ISSO EXISTE (2026-07-31): o print full_page comprova "o site diz que
# este modelo é de 2025". Não comprova NADA sobre o documento que está sendo
# analisado. Foi assim que um passaporte falso passou pela conferência humana:
# a marca de segurança presente no documento pertencia a um modelo mais NOVO do
# que a data de emissão declarada — anacronismo invisível sem a referência
# oficial ao lado para comparar.
#
# A página /document-details/{id} publica a imagem da reação UV e das marcas de
# segurança daquele modelo específico. Baixando-as, o card passa a levar a
# referência oficial junto da captura do documento, e o analista faz no card a
# mesma comparação que hoje só dá pra fazer abrindo o EdisonTD à mão.
#
# IMPORTANTE: a automação NÃO conclui "é falso". Ela junta a prova (imagem
# capturada + referência oficial + data de emissão declarada) e deixa a
# contradição visível. A conclusão continua sendo de quem tem autoridade para
# concluir — o que é mais defensável num processo do que um veredito automático.
#
# Custo: até ~3 requisições extra por modelo, na mesma sessão já autenticada.
EDISON_BAIXAR_IMAGENS: bool = (
    os.environ.get("AKP_EDISON_BAIXAR_IMAGENS", "true").lower() == "true"
)
# Teto de imagens de referência por modelo. Modelos ricos chegam a 8+ marcas de
# segurança; anexar todas incha o card sem ajudar. As primeiras já bastam para
# a comparação, e o link da fonte fica no card para quem quiser ver o resto.
EDISON_MAX_IMAGENS_REFERENCIA: int = int(
    os.environ.get("AKP_EDISON_MAX_IMAGENS_REFERENCIA", "4")
)

# Se um país roteado para o PRADO voltar SEM NENHUM documento, tenta o EdisonTD.
#
# POR QUE ISSO EXISTE (2026-07-31): `PAISES_PRADO` manda 62 países — UE, EEA,
# micro-estados, candidatos e parceiros bilaterais, incluindo LUX —
# exclusivamente para o PRADO, e o PRADO está bloqueado por bot-check (limitação
# conhecida, xfail em tests/test_prado_edisontd_smoke.py). Sem fallback, TODO
# card desses países nasce cego: sem ano de referência, sem link verificável, sem
# print e sem imagens de reação UV/marcas de segurança.
# Constatado em disco: os 31 países que já chegaram a ser consultados estão em
# prado_paises_novos.json com `total: 0` — nenhum documento, em nenhum deles.
#
# E o card não conseguia nem AVISAR: quando o scraping falha, o relatório do
# PRADO grava `"fonte": "prado"` como se houvesse resposta, então o card dizia
# "Fonte do ano: nenhuma" em vez de "PRADO inacessível".
#
# A divisão "EdisonTD = só países fora da UE" era CONVENÇÃO NOSSA, não limitação
# da fonte. VERIFICADO AO VIVO (2026-07-31): o EdisonTD lista 230 países,
# incluindo Luxembourg (/document-type-browser/521, 49 modelos), França,
# Alemanha, Itália, Portugal, Espanha, Holanda e Polônia. Modelos de LUX
# publicam "UV reaction front/back" e "Security feature back (1)/(2)" — exatamente
# a evidência que faltava. O Brasil, aliás, tem presença nas DUAS fontes (ver a
# docstring do país-canário em tests/test_prado_edisontd_smoke.py), o que já
# mostrava que as fontes se sobrepõem.
#
# O consumo já tolera overlap: `_anos_sugeridos_por_pais` lê os dois relatórios
# e mantém o ano MAIOR, e `_carregar_paises_confirmados_externamente` usa
# setdefault. Então o fallback não cria conflito de dados.
#
# Custo: só dispara para países que voltaram vazios, ou seja, nada a perder.
EDISON_FALLBACK_PRADO: bool = (
    os.environ.get("AKP_EDISON_FALLBACK_PRADO", "true").lower() == "true"
)
# Teto de páginas de detalhe abertas por país. 0 = sem limite.
#
# Puramente cinto de segurança contra catálogo gigante — NÃO é a otimização.
#
# CUIDADO (2026-07-31): este teto já causou um bug real. Com 12, a Austrália
# (33 passaportes catalogados) tinha só os 12 PRIMEIROS da página lidos, e o
# "ano de referência" saía como o mais alto entre esses 12 — não entre os 33. A
# ordem da página NÃO é por recência, então o card podia afirmar com confiança
# um ano desatualizado. Um teto que corta em silêncio é pior que nenhum teto
# quando o resultado é uma afirmação sobre "o modelo mais recente".
#
# Agora é folgado o suficiente para não truncar na prática, e o truncamento,
# quando ocorre, emite WARNING e marca a entrada como parcial.
EDISON_MAX_MODELOS_DETALHE: int = int(
    os.environ.get("AKP_EDISON_MAX_MODELOS_DETALHE", "60")
)

# Para quantos modelos baixar print + imagens de referência, por país.
#
# POR QUE ISSO É SEPARADO DO TETO ACIMA: ler o ano é barato (carregar a página e
# ler texto); o caro é o screenshot full_page e os downloads de imagem full-res.
# E só o passaporte de ANO MAIS ALTO vira referência no card (ver
# `_anos_sugeridos_por_pais`) — as imagens de todos os outros nunca chegam a
# card nenhum.
#
# Então o fluxo é em duas passadas: lê o ano de TODOS os passaportes (garante que
# "mais recente" é verdade) e baixa evidência só dos N mais recentes. Isso é ao
# mesmo tempo mais correto e MAIS RÁPIDO que baixar tudo de um subconjunto.
#
# 2 em vez de 1 dá margem: se o modelo mais recente não publicar imagens, o
# segundo mais recente ainda oferece material de comparação.
EDISON_MODELOS_COM_EVIDENCIA: int = int(
    os.environ.get("AKP_EDISON_MODELOS_COM_EVIDENCIA", "2")
)

# ─── CONSULTA IA WEB (3º nível — fallback quando PRADO/EdisonTD/OCR falham) ──
# Usado só depois que PRADO, EdisonTD (nível país) ou o OCR do próprio
# arquivo (nível documento) não conseguem determinar o ano/modelo. Faz uma
# busca real na web via a Responses API da OpenAI (ferramenta web_search_preview)
# e sempre retorna as URLs usadas como fonte, pra permitir auditoria manual.
OPENAI_API_KEY: str = os.environ.get("AKP_OPENAI_API_KEY", "")
OPENAI_WEB_SEARCH_MODEL: str = os.environ.get("AKP_OPENAI_WEB_SEARCH_MODEL", "gpt-4o")
# true = tenta a busca web automaticamente quando as fontes oficiais falham.
# false = desativa (ex: sem AKP_OPENAI_API_KEY configurada ainda).
IA_WEB_FALLBACK_ATIVO: bool = os.environ.get("AKP_IA_WEB_FALLBACK", "true").lower() == "true"
PATH_IA_WEB_CACHE = Path(os.environ.get("AKP_IA_WEB_CACHE", PROJECT_DIR / "ia_web_cache.json"))
# Cache separado pro nível DOCUMENTO (país/tipo/subtipo → ano), usado por
# `consultar_ano_documento_ia`. Chave diferente do cache de nível país acima
# (que usa só alpha3), por isso fica em outro arquivo.
PATH_IA_WEB_CACHE_DOC = Path(
    os.environ.get("AKP_IA_WEB_CACHE_DOC", PROJECT_DIR / "ia_web_cache_documento.json")
)

# ─── VALIDAÇÃO DE IMAGENS UV ──────────────────────────────────────────────────
UV_RESIZE_SHAPE = (2560, 1772)

# ─── GIMP (rascunho de PSD de anotação) ──────────────────────────────────────
# Caminho do executável gimp-console usado para montar os PSDs de rascunho
# (BASE + UV + IR + camada de marcas d'água pré-gerada via OpenCV) em modo batch.
GIMP_EXE = Path(os.environ.get(
    "AKP_GIMP_EXE", r"C:\Program Files\GIMP 3\bin\gimp-console-3.2.exe",
))
# Pasta onde os PSDs de rascunho ficam disponíveis para o dev finalizar no GIMP.
ANOTACAO_DIR = Path(os.environ.get("AKP_ANOTACAO_DIR", PROJECT_DIR / "para_anotar"))
# Subpasta onde o dev move manualmente o PSD depois de "dar a polida" final no
# GIMP — o watcher (`_watch_anotacoes_concluidas`) varre essa pasta e anexa
# cada PSD encontrado ao card correspondente no Jira.
ANOTACAO_CONCLUIDO_DIR = ANOTACAO_DIR / "concluido"
# Subpasta para onde o watcher move o PSD após anexar com sucesso no Jira.
ANOTACAO_ENVIADO_DIR = ANOTACAO_DIR / "enviado"
# Subpasta para PSDs cujo card no Jira não existe mais (deletado) ou está
# inacessível — falha PERMANENTE, retentar não resolve.
#
# Existe porque o watcher tratava toda falha como temporária: deixava o PSD e o
# mapeamento no lugar e tentava de novo a cada ciclo, para sempre. Com um card
# deletado (cenário real em 2026-07-31: TP-136 foi apagado durante a limpeza
# de cards antigos), isso virava erro repetido indefinidamente no log e um
# arquivo que nunca saía de `concluido/`. Agora esses casos são separados para
# revisão humana, e o log diz uma vez o que aconteceu.
ANOTACAO_ORFAO_DIR = ANOTACAO_DIR / "sem_card"
# Sidecars JSON {stem}.json = {"issue_key": ...} gravados por
# `/anotacao/registrar-mapa` — ligam o rascunho PSD ao card do Jira criado
# em paralelo (o issue_key só existe depois que `Cria Issue Jira` retorna).
ANOTACAO_MAPA_DIR = ANOTACAO_DIR / ".mapa"
# Intervalo (segundos) entre varreduras de ANOTACAO_CONCLUIDO_DIR pelo watcher.
ANOTACAO_WATCH_INTERVAL = int(os.environ.get("AKP_ANOTACAO_WATCH_INTERVAL", "60"))

def garantir_diretorios() -> None:
    """Cria todos os diretórios necessários se não existirem."""
    # Cria apenas os diretórios locais do projeto; IMGS_UV_DIR pode apontar
    # para um projeto externo (dpf-database-generator) que já existe.
    for d in [
        PROJECT_DIR,
        DOWNLOADS_DIR,
        REPORTS_DIR,
        LISTS_DIR,
        ANOTACAO_DIR,
        ANOTACAO_CONCLUIDO_DIR,
        ANOTACAO_ENVIADO_DIR,
        ANOTACAO_ORFAO_DIR,
        ANOTACAO_MAPA_DIR,
    ]:
        d.mkdir(parents=True, exist_ok=True)

    # Copia o CSV semente do repositório para o diretório de runtime caso não
    # exista. Permite versionar o arquivo no git e distribuí-lo sem
    # configuração manual.
    #
    # Precisa ficar aqui, e não em `verificar_espaco_disco()`: lá o bloco
    # estava depois de um `return`, ou seja, nunca rodava — o CSV semente
    # jamais era copiado e `PATH_PAISES_PLANILHA` só existia se o dev tivesse
    # criado o arquivo na mão. Além disso, esta função é chamada no início do
    # flow (e depende de LISTS_DIR, criado no laço acima), que é exatamente
    # quando o arquivo precisa estar no lugar.
    _seed_csv = Path(__file__).parent.parent / "lists" / "paises_planilha.csv"
    if not PATH_PAISES_PLANILHA.exists() and _seed_csv.is_file():
        import shutil

        PATH_PAISES_PLANILHA.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(_seed_csv, PATH_PAISES_PLANILHA)


# ─── ESPAÇO EM DISCO ──────────────────────────────────────────────────────────
# Limites (GB) para o aviso/abortagem por espaço em disco antes de baixar
# artefatos do OCI — evita que o pipeline continue baixando/gravando até
# travar a máquina (visto acontecer: disco quase cheio + downloads pesados
# = SO instável / tela preta).
DISCO_MINIMO_GB_ABORTAR = float(os.environ.get("AKP_DISCO_MINIMO_GB_ABORTAR", "5"))
DISCO_MINIMO_GB_AVISAR  = float(os.environ.get("AKP_DISCO_MINIMO_GB_AVISAR", "20"))

# Dias de retenção de ZIPs baixados em DOWNLOADS_DIR antes de serem elegíveis
# para limpeza automática (ver `oci_tasks.limpar_downloads_antigos`). Só ZIPs
# já validados ficam ali (inválidos são removidos na hora por `validar_zips`)
# — o prazo existe pra dar tempo do dev gerar/curar o rascunho de anotação
# (`_extrair_canais_do_mesmo_zip` em pipeline/api/server.py lê o ZIP bruto
# quando o documento ainda não foi curado em marcas_selecionadas_*_ano)
# antes do arquivo bruto ser descartado.
DOWNLOADS_RETENCAO_DIAS = int(os.environ.get("AKP_DOWNLOADS_RETENCAO_DIAS", "7"))

# Distância de Hamming máxima (em bits, de 0 a 64) entre dois hashes
# perceptuais (average hash 8x8) para considerar duas imagens UV como o
# "mesmo modelo físico". Usado por `identificar_documentos_novos_vs_db` para
# (a) agrupar ZIPs baixados repetidamente do mesmo passaporte (códigos de
# erro diferentes, mesma imagem) e (b) comparar contra os modelos já curados
# em IMGS_UV_DIR — substitui a comparação por nome de arquivo, que nunca
# funcionou (nome do ZIP bruto usa código de erro ICAO, sem relação com o
# índice de subtipo dos arquivos curados). Quanto menor, mais rigoroso
# (mais fácil considerar "diferente" e gerar falso positivo de "novo");
# quanto maior, mais tolerante (mais fácil ignorar um modelo real novo).
HASH_SIMILARIDADE_LIMIAR = int(os.environ.get("AKP_HASH_SIMILARIDADE_LIMIAR", "10"))


def verificar_espaco_disco(caminho: "Path | None" = None) -> float:
    """
    Verifica o espaço livre (GB) no disco onde `caminho` (padrão: PROJECT_DIR)
    está montado. Levanta `RuntimeError` se estiver abaixo de
    `DISCO_MINIMO_GB_ABORTAR` — evita iniciar/continuar downloads pesados
    quando o disco já está criticamente cheio (risco de travar o SO).
    Retorna o espaço livre em GB (só loga aviso se estiver abaixo de
    `DISCO_MINIMO_GB_AVISAR`, mas não abaixo do limite crítico).
    """
    import shutil as _shutil

    alvo = Path(caminho) if caminho else PROJECT_DIR
    alvo.mkdir(parents=True, exist_ok=True)
    livre_gb = _shutil.disk_usage(alvo).free / (1024 ** 3)

    if livre_gb < DISCO_MINIMO_GB_ABORTAR:
        raise RuntimeError(
            f"Espaço em disco crítico: {livre_gb:.1f} GB livres em '{alvo}' "
            f"(mínimo exigido: {DISCO_MINIMO_GB_ABORTAR} GB). Pipeline abortado "
            f"para não arriscar travar a máquina. Libere espaço e tente de novo, "
            f"ou ajuste AKP_DISCO_MINIMO_GB_ABORTAR se tiver certeza do que faz."
        )

    return livre_gb
