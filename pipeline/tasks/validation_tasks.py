"""
Tasks de validação:
- Validação de ZIPs (presença de Wh/UV/IR BMP)
- Identificação de artefatos com prefixo inválido
- Extração e comparação de siglas Alpha-3
- Carregamento dinâmico da planilha de países cadastrados
"""
from __future__ import annotations

import logging
import re
import sqlite3
import zipfile
from pathlib import Path
from typing import Dict, List, Optional, Set

import pandas as pd
from prefect import get_run_logger, task

from pipeline.config import (
    DB_PAISES_EXT_COL,
    DB_PAISES_EXT_TABLE,
    PAISES_PLANILHA_COL,
    PATH_DB_PAISES_EXT,
    PATH_PAISES_PLANILHA,
)

_log = logging.getLogger(__name__)

# ─── SIGLAS OFICIAIS ALPHA-3 (ICAO) ──────────────────────────────────────────

ALPHA_3_OFICIAL: Set[str] = {
    "AFG","AGO","AIA","ALB","AND","ARE","ARG","ARM","ATG","AUS","AUT","AZE",
    "BDI","BEL","BEN","BFA","BGD","BGR","BHR","BHS","BIH","BLR","BLZ","BMU",
    "BOL","BRA","BRB","BRN","BTN","BWA","CAF","CAN","CHE","CHL","CHN","CIV",
    "CMR","COD","COG","COL","COM","CPV","CRI","CUB","CYP","CZE","DEU","DJI",
    "DMA","DNK","DOM","DZA","ECU","EGY","ERI","ESP","EST","ETH","FIN","FJI",
    "FRA","FRO","GAB","GBD","GBR","GEO","GGY","GHA","GIB","GIN","GMB","GNB",
    "GNQ","GRC","GRD","GRL","GTM","GUY","HKG","HND","HRV","HTI","HUN","IDN",
    "IMN","IND","IRL","IRN","IRQ","ISL","ISR","ITA","JAM","JEY","JOR","JPN",
    "KAZ","KEN","KGZ","KHM","KNA","KOR","KWT","LAO","LBN","LBR","LBY","LIE",
    "LKA","LSO","LTU","LUX","LVA","MAC","MAR","MCO","MDA","MDG","MDV","MEX",
    "MHL","MKD","MLI","MLT","MMR","MNE","MNG","MOZ","MRT","MSR","MUS","MWI",
    "MYS","NAM","NCL","NER","NGA","NIC","NLD","NOR","NPL","NZL","OMN","PAK",
    "PAN","PER","PHL","PLW","POL","PRK","PRT","PRY","PSE","PYF","QAT","RKS",
    "ROU","RUS","RWA","SAU","SDN","SEN","SGP","SHN","SLE","SLV","SMR","SOM",
    "SRB","SSD","STP","SUR","SVK","SVN","SWE","SWZ","SYC","SYR","TCA","TCD",
    "TGO","THA","TKM","TLS","TTO","TUN","TUR","TUV","TWN","TZA","UAP","UGA",
    "UKR","UNO","URY","USA","UZB","VAT","VCT","VEN","VGB","VNM","WSM","XEC",
    "XOM","XPO","INT","YEM","ZAF","ZMB","ZWE",
}


# ─── LOADER DINÂMICO DE SIGLAS CADASTRADAS ────────────────────────────────────

def carregar_siglas_planilha(
    csv_path: Optional[Path] = None,
    col: Optional[str] = None,
    db_ext_path: Optional[Path] = None,
    db_ext_table: Optional[str] = None,
    db_ext_col: Optional[str] = None,
) -> Set[str]:
    """
    Carrega o conjunto de siglas Alpha-3 já cadastradas no sistema a partir de:

    1. SQLite externo (ex: banco do dpf-database-generator), se ``db_ext_path``
       for informado via argumento ou variável de ambiente ``AKP_DB_PAISES_EXT``.
    2. CSV local em ``csv_path`` (padrão: ``lists/paises_planilha.csv``).
    3. Fallback estático embutido no código (compatibilidade retroativa).

    A ordem garante que o dado mais atualizado sempre tem prioridade.

    Args:
        csv_path:      Caminho do CSV. None = usa ``PATH_PAISES_PLANILHA`` do config.
        col:           Nome da coluna Alpha-3 no CSV. None = usa ``PAISES_PLANILHA_COL``.
        db_ext_path:   SQLite externo. None = usa ``PATH_DB_PAISES_EXT`` do config.
        db_ext_table:  Nome da tabela no SQLite externo.
        db_ext_col:    Nome da coluna no SQLite externo.

    Returns:
        Set[str] com as siglas em maiúsculas, sem duplicatas.
    """
    csv_path    = Path(csv_path)    if csv_path    else PATH_PAISES_PLANILHA
    col         = col               if col         else PAISES_PLANILHA_COL
    db_ext_path = Path(db_ext_path) if db_ext_path else PATH_DB_PAISES_EXT
    db_ext_table = db_ext_table or DB_PAISES_EXT_TABLE
    db_ext_col   = db_ext_col   or DB_PAISES_EXT_COL

    # ── 1. SQLite externo ────────────────────────────────────────────────────
    if db_ext_path and Path(db_ext_path).is_file():
        try:
            conn = sqlite3.connect(db_ext_path)
            rows = conn.execute(
                f"SELECT DISTINCT {db_ext_col} FROM {db_ext_table} WHERE {db_ext_col} IS NOT NULL"  # noqa: S608
            ).fetchall()
            conn.close()
            siglas = {str(r[0]).strip().upper() for r in rows if r[0]}
            _log.info(
                "[PLANILHA] %d siglas carregadas do SQLite externo: %s",
                len(siglas), db_ext_path,
            )
            return siglas
        except Exception as exc:
            _log.warning("[PLANILHA] Falha ao ler SQLite externo (%s): %s — tentando CSV.", db_ext_path, exc)

    # ── 2. CSV local ─────────────────────────────────────────────────────────
    if csv_path.is_file():
        try:
            df = pd.read_csv(csv_path, dtype=str)
            if col not in df.columns:
                # Tenta heurística: primeira coluna com valores 3-letras maiúsculas
                col_detectada = next(
                    (c for c in df.columns if df[c].dropna().str.match(r"^[A-Z]{3}$").any()),
                    None,
                )
                if col_detectada:
                    _log.warning(
                        "[PLANILHA] Coluna '%s' não encontrada em '%s'. Usando '%s'.",
                        col, csv_path.name, col_detectada,
                    )
                    col = col_detectada
                else:
                    raise ValueError(f"Nenhuma coluna com siglas Alpha-3 encontrada em {csv_path.name}.")

            siglas = {v.strip().upper() for v in df[col].dropna() if str(v).strip()}
            # Filtra apenas valores que parecem Alpha-3 válidos
            siglas = {s for s in siglas if len(s) == 3 and s.isalpha()}
            _log.info("[PLANILHA] %d siglas carregadas de '%s'.", len(siglas), csv_path)
            return siglas
        except Exception as exc:
            _log.warning("[PLANILHA] Falha ao ler CSV '%s': %s — usando fallback embutido.", csv_path, exc)

    # ── 3. Fallback estático (compatibilidade retroativa) ────────────────────
    _log.warning(
        "[PLANILHA] Arquivo '%s' não encontrado. Usando lista estática embutida no código. "
        "Crie o arquivo para manter as siglas atualizadas sem alterar o fonte.",
        csv_path,
    )
    return _ALPHA_3_PLANILHA_FALLBACK.copy()


# Fallback estático — mantido apenas para compatibilidade retroativa.
# Prefira sempre manter lists/paises_planilha.csv atualizado.
_ALPHA_3_PLANILHA_FALLBACK: Set[str] = {
    "AFG","AGO","ALB","AND","ARE","ARG","ARM","ATG","AUS","AUT","AZE","BDI",
    "BEL","BEN","BFA","BGD","BGR","BHR","BHS","BLR","BLZ","BOL","BRA","BRB",
    "BTN","BWA","CAN","CHE","CHL","CHN","CIV","CMR","COD","COG","COL","CPV",
    "CRI","CUB","CYP","CZE","DEU","DMA","DNK","DOM","DZA","ECU","EGY","ESP",
    "ETH","FIN","FJI","FRA","GAB","GBR","GEO","GGY","GHA","GIN","GNB","GNQ",
    "GRC","GTM","GUY","HND","HRV","HTI","HUN","IDN","IND","IRL","IRN","IRQ",
    "ISL","ISR","ITA","JAM","JOR","JPN","KAZ","KEN","KGZ","KHM","KNA","KOR",
    "KWT","LAO","LBN","LBY","LIE","LKA","LTU","LUX","LVA","MAR","MCO","MDA",
    "MDG","MDV","MEX","MHL","MKD","MLI","MLT","MMR","MNE","MNG","MOZ","MRT",
    "MUS","MWI","MYS","NAM","NER","NGA","NIC","NLD","NOR","NPL","NZL","OMN",
    "PAK","PAN","PER","PHL","POL","PRT","PRY","QAT","ROU","RUS","RWA","SAU",
    "SDN","SEN","SGP","SLE","SLV","SOM","SRB","STP","SUR","SVK","SVN","SWE",
    "SWZ","SYC","SYR","TCD","TGO","THA","TKM","TLS","TTO","TUN","TUR","TWN",
    "TZA","UGA","UKR","URY","USA","UZB","VAT","VCT","VEN","VNM","WSM","YEM",
    "ZAF","ZMB","ZWE",
}


# ─── DETECÇÃO DE CAMADAS NO NOME DOS ARQUIVOS ────────────────────────────────

# BUG CORRIGIDO (2026-07): a checagem antiga era `"ir" in nome_minusculo`, um
# substring solto. Isso dá falso positivo com códigos Alpha-3 que contêm a
# própria sigla da camada:
#   IRQ, IRN, IRL  → contêm "ir"  → passavam como se tivessem camada Ir
#   TUV            → contém "uv"  → passava como se tivesse camada Uv
# Ou seja: um ZIP do Iraque sem NENHUMA camada infravermelha era aprovado, e o
# documento seguia adiante sem as três camadas. Agora a sigla precisa aparecer
# delimitada (início/fim do nome ou cercada por caractere não-alfabético, como
# em "..._ir.bmp" ou "Ir_....bmp"), e não colada dentro de outra palavra.
_RE_CAMADAS = {
    canal: re.compile(rf"(?:^|[^a-z])({canal})(?:[^a-z]|$)", re.IGNORECASE)
    for canal in ("wh", "uv", "ir")
}


def classificar_canal(nome: str) -> Optional[str]:
    """
    Diz a qual camada um arquivo pertence pelo nome: "Wh", "Uv", "Ir" ou None.

    Aceita as duas convenções que aparecem na prática — sigla no meio/fim do
    nome (`..._Uv_....bmp`, `..._uv.bmp`) e sigla como prefixo (`Uv_....bmp`,
    formato do ZIP montado pelo dashboard) — sem cair no falso positivo de
    substring (ver `_RE_CAMADAS`).
    """
    base = Path(nome).name.lower()
    for canal, regex in _RE_CAMADAS.items():
        if regex.search(base):
            return canal.capitalize()
    return None


def detectar_camadas_em_nomes(nomes: List[str]) -> Dict[str, bool]:
    """
    Dada a lista de nomes de arquivos de dentro de um ZIP, diz quais das três
    camadas obrigatórias estão presentes, olhando só os `.bmp`.

    Returns:
        {"Wh": bool, "Uv": bool, "Ir": bool}
    """
    bmps = [n.lower() for n in nomes if n.lower().endswith(".bmp")]
    return {
        canal.capitalize(): any(regex.search(b) for b in bmps)
        for canal, regex in _RE_CAMADAS.items()
    }


# ─── VALIDAÇÃO DE ZIPS ────────────────────────────────────────────────────────

@task(name="validar_zips")
def validar_zips(pasta: Path) -> Dict[str, List[str]]:
    """
    Percorre ZIPs em `pasta` verificando se contêm arquivos BMP de
    todas as camadas obrigatórias: Wh, Uv, Ir.

    Retorna:
        {
            "validos":   [lista de caminhos de ZIPs válidos],
            "invalidos": [lista de caminhos de ZIPs inválidos/removidos],
        }
    """
    logger = get_run_logger()
    pasta = Path(pasta)
    validos: List[str] = []
    invalidos: List[str] = []

    # Tag do país derivada da pasta de destino (DOWNLOADS_DIR/<SIGLA>), pra
    # cada linha dizer a quem pertence quando vários países rodam em paralelo.
    # Cai para "VAL" só quando a pasta não tem nome utilizável (ex: raiz).
    tag = pasta.name or "VAL"

    if not pasta.exists():
        logger.warning(f"[{tag}] Pasta não encontrada, nenhum ZIP verificado: {pasta}")
        return {"validos": validos, "invalidos": invalidos}

    for zip_path in pasta.rglob("*.zip"):
        motivo = _verificar_zip(zip_path)
        if motivo is None:
            validos.append(str(zip_path))
        else:
            invalidos.append(str(zip_path))
            logger.warning(f"[{tag}] ZIP inválido ({motivo}): {zip_path.name}")
            zip_path.unlink(missing_ok=True)

    logger.info(
        f"[{tag}] ZIPs verificados: {len(validos)} válido(s), {len(invalidos)} inválido(s)/removido(s)."
    )
    return {"validos": validos, "invalidos": invalidos}


def _verificar_zip(zip_path: Path) -> str | None:
    """
    Retorna None se o ZIP é válido, ou uma string descrevendo o motivo da invalidade.
    """
    if zip_path.stat().st_size == 0:
        return "arquivo vazio"

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            nomes = zf.namelist()
            if not nomes:
                return "ZIP sem arquivos"

            camadas = detectar_camadas_em_nomes(nomes)
            ausentes = [canal for canal, presente in camadas.items() if not presente]
            if ausentes:
                return f"camadas ausentes: {ausentes}"
    except zipfile.BadZipFile:
        return "arquivo ZIP corrompido"
    except Exception as e:
        return str(e)

    return None


# ─── ARTEFATOS COM PREFIXO INVÁLIDO ───────────────────────────────────────────

@task(name="identificar_artefatos_invalidos")
def identificar_artefatos_invalidos(lista_artefatos: List[str]) -> Dict[str, List[str]]:
    """
    Separa artefatos com prefixo Alpha-3 inválido (não começa com 3 letras maiúsculas).

    Retorna:
        {
            "validos":   [nomes válidos],
            "invalidos": [nomes inválidos],
        }
    """
    logger = get_run_logger()
    regex = re.compile(r"^[A-Z]{3}_")
    validos: List[str] = []
    invalidos: List[str] = []

    for nome in lista_artefatos:
        nome_limpo = nome.strip()
        if nome_limpo and regex.match(nome_limpo):
            validos.append(nome)
        elif nome_limpo:
            invalidos.append(nome)

    logger.info(
        f"[VAL] Artefatos — válidos: {len(validos)} | inválidos: {len(invalidos)}"
    )
    return {"validos": validos, "invalidos": invalidos}


# ─── EXTRAÇÃO E COMPARAÇÃO DE SIGLAS ──────────────────────────────────────────

@task(name="extrair_e_comparar_siglas")
def extrair_e_comparar_siglas(lista_artefatos: List[str]) -> Dict[str, object]:
    """
    Extrai siglas Alpha-3 dos artefatos e compara com as listas oficial (ICAO)
    e a planilha de países cadastrados (lida dinamicamente do CSV ou SQLite externo).

    Retorna:
        {
            "todas":                   [todas as siglas encontradas],
            "nao_na_planilha":         [oficiais mas fora da planilha → novos países!],
            "nao_oficiais":            [não reconhecidas pelo ICAO → inválidas],
            "invalidas_com_arquivos":  ["SIGLA | nome_artefato" para siglas inválidas],
            "fonte_planilha":          "csv" | "sqlite_ext" | "fallback_estatico",
        }
    """
    logger = get_run_logger()

    # Carrega planilha dinâmica — sem cache para refletir edições feitas entre execuções
    alpha3_planilha = carregar_siglas_planilha()
    fonte = (
        "sqlite_ext" if (PATH_DB_PAISES_EXT is not None and PATH_DB_PAISES_EXT.is_file())
        else "csv" if PATH_PAISES_PLANILHA.is_file()
        else "fallback_estatico"
    )
    logger.info(f"[VAL] Planilha de países carregada ({len(alpha3_planilha)} siglas, fonte: {fonte}).")

    siglas_encontradas: Set[str] = set()
    for nome in lista_artefatos:
        nome = nome.strip()
        if len(nome) >= 3 and nome[:3].isalpha() and nome[:3].isupper():
            siglas_encontradas.add(nome[:3])

    nao_na_planilha = sorted(siglas_encontradas - alpha3_planilha)
    nao_oficiais = sorted(siglas_encontradas - ALPHA_3_OFICIAL)

    # Países novos = não estão na planilha MAS são ICAO válidos
    paises_novos = sorted(set(nao_na_planilha) - set(nao_oficiais))

    invalidas_com_arquivos: List[str] = [
        f"{nome[:3]} | {nome}"
        for nome in lista_artefatos
        if nome.strip() and nome[:3] in set(nao_oficiais)
    ]

    logger.info(
        f"[VAL] Siglas — total: {len(siglas_encontradas)} | "
        f"novos países: {len(paises_novos)} | inválidas (não-ICAO): {len(nao_oficiais)}"
    )
    if paises_novos:
        logger.info(f"[VAL] Países novos detectados: {paises_novos}")

    return {
        "todas": sorted(siglas_encontradas),
        "nao_na_planilha": paises_novos,
        "nao_oficiais": nao_oficiais,
        "invalidas_com_arquivos": invalidas_com_arquivos,
        "fonte_planilha": fonte,
    }
