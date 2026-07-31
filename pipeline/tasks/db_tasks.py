"""
Tasks do banco de dados SQLite:
- Criação e migração de tabelas
- Inserção de documentos e embeddings
- Atualização de métricas
- Marcação de registros sem data como inutilizáveis
- Exportação CSV para PowerBI
- Correção e redimensionamento de imagens UV
"""
from __future__ import annotations

import io
import json
import sqlite3
import subprocess
import zipfile
from glob import glob
from pathlib import Path
from typing import List, Optional

import re
import pandas as pd
from PIL import Image, UnidentifiedImageError
from prefect import get_run_logger, task

from pipeline.config import (
    DB_PATH,
    DOWNLOADS_DIR,
    ERROS_MODELO_DESCONHECIDO,
    HASH_SIMILARIDADE_LIMIAR,
    IMGS_UV_DIR,
    PATH_LAYERS_JSON,
    PATH_PAISES_ISO,
    PATH_SECURITY_EXE,
    REPORTS_DIR,
    SUBPROCESS_TIMEOUT_S,
    UV_RESIZE_SHAPE,
)
from pipeline.tasks.jira_tasks import buscar_cards_por_pais

# ─── SCHEMA SQL ───────────────────────────────────────────────────────────────

_DDL_DOCUMENT_ID = """
CREATE TABLE IF NOT EXISTS DOCUMENT_ID (
    id      INTEGER PRIMARY KEY AUTOINCREMENT UNIQUE NOT NULL,
    country TEXT    NOT NULL,
    type    TEXT    NOT NULL,
    subtype INTEGER NOT NULL,
    model   VARCHAR,
    status  TEXT    NOT NULL DEFAULT 'active',
    UNIQUE (country, type, subtype) ON CONFLICT ROLLBACK
);
"""

_DDL_EMBEDDINGS = """
CREATE TABLE IF NOT EXISTS EMBEDDINGS (
    doc_id    INTEGER NOT NULL REFERENCES DOCUMENT_ID(id)
              ON DELETE CASCADE ON UPDATE CASCADE,
    sample    INTEGER NOT NULL,
    embedding BLOB    NOT NULL,
    metrics   TEXT,
    version   TEXT    NOT NULL,
    UNIQUE (doc_id, sample) ON CONFLICT ROLLBACK
);
"""

_MIGRATION_ADD_STATUS = """
ALTER TABLE DOCUMENT_ID ADD COLUMN status TEXT NOT NULL DEFAULT 'active';
"""


# ─── CONEXÃO ──────────────────────────────────────────────────────────────────

def _connect(db_path: Path = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


# ─── CRIAR / MIGRAR ───────────────────────────────────────────────────────────

@task(name="criar_banco")
def criar_banco(db_path: Path = DB_PATH, limpar: bool = False) -> Path:
    """
    Cria o banco SQLite com as tabelas DOCUMENT_ID e EMBEDDINGS.
    Se `limpar=True`, apaga os dados existentes (mantém estrutura).
    Aplica migração para adicionar coluna `status` se ainda não existir.
    """
    logger = get_run_logger()
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = _connect(db_path)
    cur = conn.cursor()

    cur.executescript(_DDL_DOCUMENT_ID + _DDL_EMBEDDINGS)

    # Migração: adiciona coluna status se não existir
    cols = {row[1] for row in cur.execute("PRAGMA table_info(DOCUMENT_ID)")}
    if "status" not in cols:
        try:
            cur.execute(_MIGRATION_ADD_STATUS)
            conn.commit()
            logger.info("[DB] Coluna 'status' adicionada à tabela DOCUMENT_ID.")
        except sqlite3.OperationalError:
            pass  # já existe

    if limpar:
        cur.execute("DELETE FROM DOCUMENT_ID")
        cur.execute("DELETE FROM EMBEDDINGS")
        cur.execute("DELETE FROM sqlite_sequence WHERE name='DOCUMENT_ID'")
        conn.commit()
        logger.info("[DB] Dados existentes apagados.")

    conn.close()
    logger.info(f"[DB] Banco pronto em: {db_path}")
    return db_path


# ─── INSERÇÃO DE DOCUMENTOS ───────────────────────────────────────────────────

@task(name="inserir_documentos_de_pasta")
def inserir_documentos_de_pasta(
    pasta_imgs: Path = IMGS_UV_DIR,
    db_path: Path = DB_PATH,
) -> List[dict]:
    """
    Lê arquivos de imagem da pasta de referência UV (recursivamente) e popula DOCUMENT_ID.
    Suporta .jpg/.jpeg/.png (padrão do dpf-database-generator) e .bmp (AK Reader).
    Nome esperado: <COUNTRY>_<TYPE>_<SUBTYPE>[_<SAMPLE>][_<ANO>][_sufixos].ext
    Retorna lista de dicts com os dados inseridos.
    """
    import re as _re
    logger = get_run_logger()
    pasta_imgs = Path(pasta_imgs)

    # Coleta arquivos de todos os formatos suportados
    files: list = []
    for ext in ("*.jpg", "*.jpeg", "*.png", "*.bmp"):
        files.extend(pasta_imgs.rglob(ext))

    conn = _connect(db_path)
    cur = conn.cursor()
    inseridos: List[dict] = []

    for f in files:
        stem = Path(f).stem
        tokens = stem.split("_")
        if len(tokens) < 3:
            logger.warning(f"[DB] Arquivo ignorado (formato inesperado): {f}")
            continue

        country, doc_type, subtype = tokens[0], tokens[1], tokens[2]

        # Extrai o ano: procura o primeiro token de 4 dígitos (1900-2099) a partir do índice 3.
        year = "ND"
        for tok in tokens[3:]:
            if _re.match(r"^(19|20)\d{2}$", tok):
                year = tok
                break

        try:
            cur.execute(
                "INSERT INTO DOCUMENT_ID (country, type, subtype, model) VALUES (?, ?, ?, ?)",
                [country, doc_type, subtype, year],
            )
            conn.commit()
            doc_id = cur.lastrowid
            inseridos.append({"id": doc_id, "country": country, "type": doc_type, "subtype": subtype, "year": year})
        except sqlite3.IntegrityError:
            pass  # já existe

    conn.close()
    logger.info(f"[DB] {len(inseridos)} documentos inseridos de '{pasta_imgs}' ({len(files)} imagens encontradas).")
    return inseridos


# ─── ENRIQUECIMENTO DE ANO VIA OCR JSON ──────────────────────────────────────

@task(name="atualizar_anos_ocr")
def atualizar_anos_ocr(
    downloads_dir: Path = DOWNLOADS_DIR,
    db_path: Path = DB_PATH,
) -> int:
    """
    Resolve o ano (model='ND') de documentos já curados relacionando-os ao ZIP
    baixado de origem por comparação visual (hash perceptual da imagem UV) —
    mesma técnica usada em `identificar_documentos_novos_vs_db`.

    Antes, o agrupamento usava os 3 primeiros tokens do NOME do ZIP baixado
    (ex: AFG_ICAO_Ak_Err_11_...) tentando bater com (country, type, subtype)
    do DOCUMENT_ID (ex: AFG, P, 3) — vocabulários diferentes que nunca batiam
    (confirmado: das 104 linhas 'ND' reais no banco, 0 foram resolvidas
    historicamente por esta função). A curadoria manual (galeria HTML do
    ak-pass-filter) liga o modelo curado ao ZIP de origem só "no olho", durante
    a sessão — a legenda da galeria mostra o nome do ZIP ao lado da imagem,
    mas isso nunca fica registrado em lugar nenhum depois que o arquivo é
    salvo com a nomenclatura curada (COD_TIPO_SUBTIPO_SEQ_ANO). Por isso, pra
    achar de novo o ZIP certo aqui, comparamos a imagem já curada (referência
    em IMGS_UV_DIR) contra as imagens UV de todos os ZIPs baixados do mesmo
    país via hash perceptual — a foto é sempre a mesma, então o hash bate
    mesmo sem nenhuma relação entre os nomes dos arquivos.

    Estratégia por ZIP encontrado (ordem de prioridade):
      1. Campo ``MODELO`` no JSON ``OcrJsonOut_*.json``, se não for 'ND'/vazio.
      2. Ano extraído de ``DATE_ISSUE`` (último número de 2 dígitos → 20xx).
    """
    logger = get_run_logger()
    downloads_dir = Path(downloads_dir)
    limiar = HASH_SIMILARIDADE_LIMIAR

    def _ano_de_date(date_str: str) -> Optional[str]:
        """Extrai ano de string como '25 FEB/FEB 16' → '2016'."""
        nums = re.findall(r"\d+", date_str)
        for n in reversed(nums):
            if len(n) == 2:
                yr = int(n)
                return str(2000 + yr) if yr <= 50 else str(1900 + yr)
            if len(n) == 4 and re.match(r"^(19|20)\d{2}$", n):
                return n
        return None

    def _ano_do_ocr_json(zip_path: Path) -> Optional[str]:
        try:
            with zipfile.ZipFile(zip_path) as zf:
                for name in zf.namelist():
                    if "OcrJsonOut" in name and name.endswith(".json"):
                        try:
                            data = json.loads(zf.read(name))
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            # OCR de documento malformado/mal capturado pode gravar
                            # bytes inválidos (ex: campo TYPE com lixo binário em vez
                            # de um único caractere) — um JSON corrompido não pode
                            # derrubar o pipeline inteiro, só esse documento fica
                            # sem ano resolvido por OCR.
                            continue
                        modelo = str(data.get("MODELO", "")).strip()
                        if modelo and modelo.upper() != "ND" and re.match(r"^(19|20)\d{2}$", modelo):
                            return modelo
                        date_issue = str(data.get("DATE_ISSUE", ""))
                        if date_issue:
                            ano = _ano_de_date(date_issue)
                            if ano:
                                return ano
        except (zipfile.BadZipFile, OSError, KeyError):
            return None
        return None

    if not downloads_dir.is_dir():
        logger.info("[DB] Pasta de downloads não encontrada: '%s'. Nada a resolver via OCR.", downloads_dir)
        return 0

    conn = _connect(db_path)
    pendentes = conn.execute(
        "SELECT id, country, type, subtype FROM DOCUMENT_ID WHERE model='ND'"
    ).fetchall()

    if not pendentes:
        conn.close()
        logger.info("[DB] Nenhum registro 'ND' pendente de resolução via OCR.")
        return 0

    # Hasheia a imagem UV de cada ZIP baixado, uma vez por país.
    zips_por_pais: dict = {}
    for pais_dir in sorted(p for p in downloads_dir.iterdir() if p.is_dir()):
        entradas = []
        for z in sorted(pais_dir.rglob("*.zip")):
            dados_bmp = _extrair_bmp_uv(z)
            if dados_bmp is None:
                continue
            h = _hash_perceptual(dados_bmp)
            if h is not None:
                entradas.append((h, z))
        if entradas:
            zips_por_pais[pais_dir.name.upper()] = entradas

    atualizados = 0
    for doc_id, country, doc_type, subtype in pendentes:
        pais = str(country).upper()
        candidatos_zip = zips_por_pais.get(pais)
        if not candidatos_zip:
            continue

        # Acha a imagem já curada correspondente a este (country, type, subtype)
        ref_path = next(
            (p for ext in ("jpg", "jpeg", "png", "bmp")
             for p in Path(IMGS_UV_DIR).glob(f"{country}_{doc_type}_{subtype}_*.{ext}")),
            None,
        )
        if ref_path is None:
            continue

        hash_ref = _hash_perceptual(ref_path.read_bytes())
        if hash_ref is None:
            continue

        ano_encontrado: Optional[str] = None
        for h_zip, zip_path in candidatos_zip:
            if _distancia_hamming(h_zip, hash_ref) > limiar:
                continue
            ano_encontrado = _ano_do_ocr_json(zip_path)
            if ano_encontrado:
                break

        if ano_encontrado:
            # Também reverte status='unusable' → 'active': se esse registro já
            # tinha sido escanteado por `marcar_sem_data_inutilizavel` numa
            # execução anterior (ou antes desta correção de ordem), resolver o
            # ano agora precisa desfazer o escanteio — senão o documento fica
            # com data válida mas continua marcado como inutilizável pra sempre.
            conn.execute(
                "UPDATE DOCUMENT_ID SET model=?, status='active' WHERE id=?",
                [ano_encontrado, doc_id],
            )
            conn.commit()
            atualizados += 1
            logger.info(f"[DB] {country}/{doc_type}/{subtype} → model={ano_encontrado} (reativado)")

    conn.close()
    logger.info(f"[DB] Anos atualizados via OCR JSON: {atualizados} registros.")
    return atualizados


# ─── IDENTIFICAÇÃO DE DOCUMENTOS NOVOS VS BANCO ───────────────────────────────

def _extrair_bmp_uv(zip_path: Path) -> Optional[bytes]:
    """Lê o primeiro .bmp com 'uv' no nome de dentro de um ZIP baixado."""
    try:
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                fname = info.filename.lower()
                if fname.endswith(".bmp") and "uv" in fname:
                    return zf.read(info.filename)
    except (zipfile.BadZipFile, OSError, KeyError):
        return None
    return None


_RE_CODIGO_ERRO = re.compile(r"_Err_(\d+)_", re.IGNORECASE)


def _codigo_erro_zip(zip_path: Path) -> Optional[int]:
    """
    Extrai o código de erro ICAO (máscara de bits) do nome do ZIP baixado
    (ex: AFG_ICAO_Ak_Err_11_....zip -> 11). Retorna None se o nome não seguir
    o padrão esperado.
    """
    m = _RE_CODIGO_ERRO.search(zip_path.name)
    return int(m.group(1)) if m else None


def _hash_perceptual(dados_imagem: bytes, tamanho: int = 8) -> Optional[int]:
    """
    Average hash (aHash): reduz a imagem a `tamanho`x`tamanho` em tons de
    cinza e monta um inteiro de `tamanho`² bits — 1 onde o pixel é maior ou
    igual à média, 0 caso contrário. Robusto a pequenas diferenças de
    compressão/ruído entre capturas do mesmo passaporte, mas sensível a
    diferenças reais de desenho/cor entre modelos distintos.
    """
    try:
        img = (
            Image.open(io.BytesIO(dados_imagem))
            .convert("L")
            .resize((tamanho, tamanho), Image.LANCZOS)
        )
    except (UnidentifiedImageError, OSError, ValueError):
        return None
    pixels = list(img.getdata())
    media = sum(pixels) / len(pixels)
    bits = 0
    for p in pixels:
        bits = (bits << 1) | (1 if p >= media else 0)
    return bits


def _distancia_hamming(a: int, b: int) -> int:
    return bin(a ^ b).count("1")


@task(name="identificar_documentos_novos_vs_db")
def identificar_documentos_novos_vs_db(
    downloads_dir: Path = DOWNLOADS_DIR,
    db_path: Path = DB_PATH,
) -> List[dict]:
    """
    Compara visualmente (hash perceptual da imagem UV) os documentos baixados
    do bucket OCI contra os modelos já curados em IMGS_UV_DIR — a mesma
    comparação feita manualmente na galeria HTML: abrir a imagem UV de cada
    passaporte baixado e ver se ela é visualmente diferente de tudo que já
    está na pasta de marcas selecionadas daquele país.

    Substitui a comparação antiga por nome de arquivo (country/type/subtype
    extraídos do nome do ZIP), que nunca funcionou de verdade: o ZIP baixado
    usa o código de erro ICAO no nome (ex: AFG_ICAO_Ak_Err_11_...) — sem
    nenhuma relação com o índice de subtipo usado nos arquivos já curados
    (ex: AFG_P_3_...). Comparar os dois por texto nunca podia dar certo.

    FILTRO POR CÓDIGO DE ERRO (autoritativo, vem do próprio AKOCR): só
    considera candidato a "modelo novo" o ZIP cujo código de erro ICAO esteja
    em ERROS_MODELO_DESCONHECIDO ({4, 8, 12, 14, 15} — "modelo de passaporte
    desconhecido" / "marcas de segurança desconhecidas", conforme a tabela
    oficial de códigos e a documentação interna do processo de análise). Esse
    código já é o resultado do AKOCR comparando o embedding Antheus do
    documento contra o modelo treinado (base_emb) com limiar min_dist >= 0.6
    → "Modelo não encontrado" — é o mesmo classificador que tentaríamos
    reproduzir aqui, só que já rodou em campo, no aparelho, com o modelo de
    verdade. ZIPs com outros códigos (ex: 11, 16, 17) são falha de OCR/MRZ
    sem relação com modelo desconhecido e nunca deveriam virar candidato —
    incluí-los era a causa da enxurrada de falsos positivos (ex: 139
    "modelos novos" no EGY, a maioria captura repetida de modelos já
    treinados, só com problema de OCR).

    Estratégia:
      1. Agrupa os ZIPs baixados por país, já filtrados por código de erro;
         extrai a imagem UV (.bmp) de cada um e calcula um hash perceptual
         (average hash 8x8).
      2. Agrupa ZIPs com hash muito parecido (distância de Hamming <=
         HASH_SIMILARIDADE_LIMIAR) — é o mesmo passaporte físico baixado
         várias vezes por causa de amostras diferentes (o hash aqui serve só
         pra desduplicar, não pra decidir "é novo").
      3. Compara o hash representante de cada grupo contra os hashes dos
         modelos já curados do mesmo país (arquivos em IMGS_UV_DIR).
      4. Grupos sem nenhuma correspondência próxima são modelos genuinamente
         novos — recebem subtype = (maior subtype já usado no país) + 1, +2...

    Salva o resultado em REPORTS_DIR/documentos_novos.json, incluindo
    "zip_path" (ZIP de origem do candidato) para uso posterior pelo endpoint
    de imagem (`/pipeline/modelos_novos/{cod}/{subtipo}/imagem_uv`) e "hash"
    (usado para reaproveitar o mesmo subtype entre execuções, enquanto o
    candidato não for curado — ver seção 2.5 abaixo).

    EFEITO COLATERAL IMPORTANTE: também insere um placeholder
    (model='ND', status='active') em DOCUMENT_ID para cada candidato novo.
    Sem isso, `/marcas/gaps-oracle` nunca encontraria nenhum registro para
    esse (country, type, subtype) — `inserir_documentos_de_pasta` só cria
    linhas em DOCUMENT_ID a partir de IMGS_UV_DIR (pasta curada), e um
    candidato genuinamente novo por definição ainda não está lá. Sem o
    placeholder, o endpoint classificava esses casos como
    "erro_processamento" e os descartava, em vez de exibi-los como gap real.

    Retorna:
        Lista de dicts [{"country", "type", "subtype", "zip_path", "hash"}]
    """
    logger = get_run_logger()
    downloads_dir = Path(downloads_dir)
    limiar = HASH_SIMILARIDADE_LIMIAR

    # ── 1. Descobre o maior subtype já em uso por país (banco local + refs) ──
    maior_subtype: dict = {}

    if Path(db_path).is_file():
        conn = _connect(db_path)
        rows = conn.execute("SELECT country, subtype FROM DOCUMENT_ID").fetchall()
        conn.close()
        for country, subtype in rows:
            try:
                sub_int = int(subtype)
            except (TypeError, ValueError):
                continue
            key = str(country).upper()
            maior_subtype[key] = max(maior_subtype.get(key, 0), sub_int)

    # ── 2. Carrega hashes das imagens já curadas (fonte primária de verdade) ──
    # hashes_por_pais: {país: [(subtype_int, hash_int), ...]}
    hashes_por_pais: dict = {}
    imgs_ref_dir = Path(IMGS_UV_DIR)
    if imgs_ref_dir.is_dir():
        ref_count = 0
        for ext in ("*.jpg", "*.jpeg", "*.png", "*.bmp"):
            for img_path in imgs_ref_dir.rglob(ext):
                tokens = img_path.stem.split("_")
                if len(tokens) < 3:
                    continue
                pais = tokens[0].upper()
                try:
                    sub_int = int(tokens[2])
                except ValueError:
                    continue
                h = _hash_perceptual(img_path.read_bytes())
                if h is None:
                    continue
                hashes_por_pais.setdefault(pais, []).append((sub_int, h))
                maior_subtype[pais] = max(maior_subtype.get(pais, 0), sub_int)
                ref_count += 1
        logger.info(
            "[DB] %d imagens de referência lidas e com hash calculado de '%s'.",
            ref_count, imgs_ref_dir,
        )
    else:
        logger.warning(
            "[DB] Pasta de referência UV não encontrada: '%s'. "
            "Defina AKP_IMGS_UV_DIR ou coloque o projeto dpf-database-generator "
            "como irmão deste projeto.",
            imgs_ref_dir,
        )

    if not downloads_dir.is_dir():
        logger.info("[DB] Pasta de downloads não encontrada: '%s'. Nada a comparar.", downloads_dir)
        return []

    # ── 2.5 Carrega candidatos pendentes (ainda não curados) da rodada anterior
    # Sem isso, cada rodada recalcula "maior subtype + 1" do zero: se um país
    # tiver 2 candidatos novos numa rodada e só 1 for curado antes da próxima,
    # o candidato restante mudaria de número — quebrando a associação com o
    # zip_path salvo. Reaproveitar o subtype de quem ainda não foi curado
    # mantém o número estável até a curadoria acontecer de verdade.
    # pendentes_por_pais: {país: [(subtype_int, hash_int), ...]}
    pendentes_por_pais: dict = {}
    report_path = REPORTS_DIR / "documentos_novos.json"
    if report_path.is_file():
        try:
            anteriores = json.loads(report_path.read_text("utf-8"))
        except (json.JSONDecodeError, OSError):
            anteriores = []
        for doc in anteriores:
            pais_ant = str(doc.get("country", "")).upper()
            hash_hex = doc.get("hash")
            sub_ant = doc.get("subtype")
            if not hash_hex or sub_ant is None:
                continue
            try:
                h_ant = int(hash_hex, 16)
                sub_ant_int = int(sub_ant)
            except (TypeError, ValueError):
                continue
            # Só reaproveita o número se ele ainda NÃO foi curado nesse meio
            # tempo (senão o subtype já está "gasto" pela curadoria de verdade).
            ja_curado = any(sub == sub_ant_int for sub, _ in hashes_por_pais.get(pais_ant, []))
            if ja_curado:
                continue
            pendentes_por_pais.setdefault(pais_ant, []).append((sub_ant_int, h_ant))
            maior_subtype[pais_ant] = max(maior_subtype.get(pais_ant, 0), sub_ant_int)

    # ── 3. Para cada país, agrupa ZIPs baixados por hash e compara ────────────
    # Conexão usada pra registrar um placeholder (model='ND') em DOCUMENT_ID
    # pra cada candidato novo — sem isso, `/marcas/gaps-oracle` nunca acha o
    # registro desse candidato (ele só existiria em DOCUMENT_ID depois que
    # `inserir_documentos_de_pasta` rodasse sobre IMGS_UV_DIR, ou seja, só
    # DEPOIS que alguém já tivesse curado o arquivo — nunca antes), e por
    # isso classifica o gap como "erro_processamento" e o descarta em vez de
    # exibi-lo para revisão no n8n.
    conn_insercao = _connect(db_path) if Path(db_path).is_file() else None

    novos: List[dict] = []
    total_pulados_erro = 0
    for pais_dir in sorted(p for p in downloads_dir.iterdir() if p.is_dir()):
        pais = pais_dir.name.upper()
        zips_todos = sorted(pais_dir.rglob("*.zip"))
        if not zips_todos:
            continue

        # Filtro autoritativo: só ZIPs cujo código de erro ICAO indica modelo/
        # marcas de segurança desconhecidas entram na comparação visual.
        # Descarta aqui falhas de OCR/MRZ (ex: Err_16, Err_17) que nada têm a
        # ver com modelo novo, mesmo que tenham sido baixadas (ERROS_PADRAO é
        # mais amplo, pensado pra outros fins de análise).
        zips = [z for z in zips_todos if _codigo_erro_zip(z) in ERROS_MODELO_DESCONHECIDO]
        total_pulados_erro += len(zips_todos) - len(zips)
        if not zips:
            continue

        refs_pais = hashes_por_pais.get(pais, [])
        pendentes_pais = pendentes_por_pais.get(pais, [])

        # grupos: [(hash_representante, zip_path_representante, subtype_reaproveitado_ou_None)]
        grupos: List[tuple] = []
        for zip_path in zips:
            dados_bmp = _extrair_bmp_uv(zip_path)
            if dados_bmp is None:
                continue
            h = _hash_perceptual(dados_bmp)
            if h is None:
                continue

            # Já bate com um modelo curado? Ignora — não é novo.
            if any(_distancia_hamming(h, hr) <= limiar for _, hr in refs_pais):
                continue

            # Já bate com um candidato pendente de rodada anterior? Reaproveita o subtype.
            subtype_reaproveitado = next(
                (sub for sub, h_pend in pendentes_pais if _distancia_hamming(h, h_pend) <= limiar),
                None,
            )

            # Já bate com um grupo já visto nesta mesma execução? Agrupa.
            achou_grupo = any(
                _distancia_hamming(h, h_grupo) <= limiar for h_grupo, _, _ in grupos
            )
            if not achou_grupo:
                grupos.append((h, zip_path, subtype_reaproveitado))

        # Atribui subtype: reaproveita o número pendente quando existir; senão
        # usa o próximo disponível para o país.
        proximo_subtype = maior_subtype.get(pais, 0)
        for h_grupo, zip_representante, subtype_reaproveitado in grupos:
            if subtype_reaproveitado is not None:
                subtype_final = subtype_reaproveitado
            else:
                proximo_subtype += 1
                subtype_final = proximo_subtype
            novos.append({
                "country": pais,
                "type": "P",
                "subtype": str(subtype_final),
                "zip_path": str(zip_representante),
                "hash": format(h_grupo, "x"),
            })
            if conn_insercao is not None:
                conn_insercao.execute(
                    "INSERT OR IGNORE INTO DOCUMENT_ID (country, type, subtype, model, status) "
                    "VALUES (?, 'P', ?, 'ND', 'active')",
                    [pais, subtype_final],
                )
                conn_insercao.commit()
        if proximo_subtype != maior_subtype.get(pais, 0):
            maior_subtype[pais] = proximo_subtype

    if conn_insercao is not None:
        conn_insercao.close()

    logger.info(
        "[DB] %d documento(s) genuinamente novo(s) identificado(s) por comparação visual "
        "(%d ZIP(s) descartado(s) por código de erro fora de %s).",
        len(novos), total_pulados_erro, sorted(ERROS_MODELO_DESCONHECIDO),
    )

    # ── 4. Persiste relatório de novos documentos ─────────────────────────
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(novos, indent=2, ensure_ascii=False), encoding="utf-8")
    if novos:
        logger.info("[DB] Relatório de documentos novos salvo em: %s", report_path)

    return novos


# ─── PRÉ-FILTRO ANTES DE BAIXAR (banco local + Jira) ─────────────────────────

_RE_NOME_ARTEFATO = re.compile(r"^([A-Z]{3})_([A-Z0-9]+)_(\d+)", re.IGNORECASE)


@task(name="pre_filtrar_candidatos_novos")
def pre_filtrar_candidatos_novos(
    nomes: List[str],
    db_path: Path = DB_PATH,
) -> dict:
    """
    Filtra a lista de NOMES de artefatos vindos do OCI (ainda não baixados)
    contra o banco local e o Jira, ANTES de gastar download + IA com eles.

    Ordem de checagem (do mais barato pro mais caro):
      0. Descarta artefatos em quarentena (capturas já julgadas
         inaproveitáveis — ver `pipeline/tasks/quarentena.py`).
      1. Extrai (country, type, subtype) direto do nome do artefato — sem I/O.
      2. Compara contra o passport.db local — leitura SQL rápida.
      3. Para o que sobrou, consulta o Jira por país (1 chamada por país,
         não por item) — se o país já tem card [AK-PASS] aberto, os itens
         desse país ficam de fora do lote a baixar, mas são reportados
         separadamente (não descartados silenciosamente).

    Retorna:
        {
            "para_baixar": [...],        # nomes que sobreviveram aos filtros
            "ja_no_banco": [...],        # nomes cujo (país,tipo,subtipo) já está treinado
            "ja_tem_card_jira": [...],   # nomes cujo país já tem card Jira aberto
            "em_quarentena": [...],      # nomes descartados permanentemente
        }
    """
    logger = get_run_logger()

    # ── 0. Quarentena: capturas descartadas não voltam pro lote ───────────
    from pipeline.tasks.quarentena import filtrar as _filtrar_quarentena

    separado = _filtrar_quarentena(nomes)
    em_quarentena = separado["em_quarentena"]
    if em_quarentena:
        logger.info(
            "[Pré-filtro] %d artefato(s) em quarentena fora do lote.", len(em_quarentena)
        )
    nomes = separado["liberados"]

    # ── 1. Agrupa nomes por (country, type, subtype), sem baixar nada ─────
    combo_para_nomes: dict[tuple[str, str, str], List[str]] = {}
    for nome in nomes:
        m = _RE_NOME_ARTEFATO.match(Path(nome).name)
        if not m:
            continue
        combo = (m.group(1).upper(), m.group(2).upper(), m.group(3))
        combo_para_nomes.setdefault(combo, []).append(nome)

    if not combo_para_nomes:
        logger.info("[Pré-filtro] Nenhum nome reconhecido no padrão esperado.")
        return {
            "para_baixar": [],
            "ja_no_banco": [],
            "ja_tem_card_jira": [],
            "em_quarentena": em_quarentena,
        }

    # ── 2. Filtra contra o banco local (rápido, 1 query) ───────────────────
    docs_no_db: set = set()
    if Path(db_path).is_file():
        conn = _connect(db_path)
        rows = conn.execute("SELECT country, type, subtype FROM DOCUMENT_ID").fetchall()
        conn.close()
        docs_no_db = {(str(r[0]).upper(), str(r[1]).upper(), str(r[2])) for r in rows}

    combos_pendentes = {c: v for c, v in combo_para_nomes.items() if c not in docs_no_db}
    ja_no_banco = [n for c, v in combo_para_nomes.items() if c in docs_no_db for n in v]

    logger.info(
        "[Pré-filtro] %d combinação(ões) únicas | %d combo(s) pendente(s) de checagem no Jira.",
        len(combo_para_nomes), len(combos_pendentes),
    )

    # ── 3. Para o que sobrou, consulta Jira por país (1 chamada/país) ──────
    paises_pendentes = sorted({c[0] for c in combos_pendentes})
    paises_com_card: set = set()
    for pais in paises_pendentes:
        issues = buscar_cards_por_pais(cod=pais)
        if issues:
            paises_com_card.add(pais)
            logger.info(
                "[Pré-filtro] %s já tem %d card(s) aberto(s) no Jira — pulando nesta rodada.",
                pais, len(issues),
            )

    para_baixar: List[str] = []
    ja_tem_card_jira: List[str] = []
    for combo, lista_nomes in combos_pendentes.items():
        if combo[0] in paises_com_card:
            ja_tem_card_jira.extend(lista_nomes)
        else:
            para_baixar.extend(lista_nomes)

    logger.info(
        "[Pré-filtro] RESULTADO: %d para baixar | %d já no banco | "
        "%d já com card Jira aberto | %d em quarentena.",
        len(para_baixar), len(ja_no_banco), len(ja_tem_card_jira), len(em_quarentena),
    )

    return {
        "para_baixar": para_baixar,
        "ja_no_banco": ja_no_banco,
        "ja_tem_card_jira": ja_tem_card_jira,
        "em_quarentena": em_quarentena,
    }


@task(name="gerar_embeddings")
def gerar_embeddings(
    pasta_imgs: Path = IMGS_UV_DIR,
    db_path: Path = DB_PATH,
    exe_path: Path = PATH_SECURITY_EXE,
) -> None:
    """Chama ak-security-marks.exe para gerar embeddings no banco."""
    logger = get_run_logger()
    exe = Path(exe_path)
    if not exe.exists():
        raise FileNotFoundError(f"Executável não encontrado: {exe}")

    cmd = [str(exe), str(pasta_imgs), str(db_path)]
    try:
        out = subprocess.check_output(cmd, stderr=subprocess.STDOUT, timeout=SUBPROCESS_TIMEOUT_S)
        logger.info(f"[DB] Embeddings gerados:\n{out.decode('utf-8', errors='replace')}")
    except subprocess.TimeoutExpired:
        logger.error(f"[DB] Timeout após {SUBPROCESS_TIMEOUT_S}s ao gerar embeddings.")
        raise
    except subprocess.CalledProcessError as e:
        logger.error(f"[DB] Erro ao gerar embeddings: {e.output.decode('utf-8', errors='replace')}")
        raise


# ─── MÉTRICAS ─────────────────────────────────────────────────────────────────

@task(name="atualizar_metricas")
def atualizar_metricas(
    pasta_imgs: Path = IMGS_UV_DIR,
    db_path: Path = DB_PATH,
    layers_json_path: Path = PATH_LAYERS_JSON,
) -> None:
    """Atualiza a coluna metrics em EMBEDDINGS com dados do JSON de métricas."""
    logger = get_run_logger()
    with open(layers_json_path, "r", encoding="utf-8") as jf:
        metrics_json = json.load(jf)

    conn = _connect(db_path)
    cur = conn.cursor()

    files = glob(str(Path(pasta_imgs) / "*"))
    atualizados = 0

    for f in files:
        stem = Path(f).stem
        tokens = stem.split("_")
        if len(tokens) < 3:
            continue
        country, doc_type, subtype = tokens[0], tokens[1], tokens[2]
        key = f"{country}_{doc_type}_{subtype}"

        row = cur.execute(
            "SELECT id FROM DOCUMENT_ID WHERE country=? AND type=? AND subtype=?",
            [country, doc_type, subtype],
        ).fetchone()
        if not row:
            continue

        doc_id = row[0]
        raw_metrics = metrics_json.get(key)
        if raw_metrics is None:
            logger.warning(f"[DB] Chave '{key}' não encontrada no JSON de métricas.")
            continue

        doc_metrics = json.dumps(raw_metrics)
        cur.execute("UPDATE EMBEDDINGS SET metrics=? WHERE doc_id=?", [doc_metrics, doc_id])
        atualizados += 1

    conn.commit()
    conn.close()
    logger.info(f"[DB] Métricas atualizadas para {atualizados} documentos.")


# ─── MARCAR SEM DATA COMO INUTILIZÁVEL ────────────────────────────────────────

@task(name="marcar_sem_data_inutilizavel")
def marcar_sem_data_inutilizavel(db_path: Path = DB_PATH) -> int:
    """
    Marca como 'unusable' todos os registros em DOCUMENT_ID
    onde o campo model = 'ND' (Não Definido / sem data).
    Retorna a quantidade de registros marcados.
    """
    logger = get_run_logger()
    conn = _connect(db_path)
    cur = conn.cursor()

    cur.execute(
        "UPDATE DOCUMENT_ID SET status='unusable' WHERE model='ND' AND status='active'"
    )
    count = cur.rowcount
    conn.commit()
    conn.close()

    logger.info(f"[DB] {count} documentos sem data marcados como 'unusable'.")
    return count


# ─── EXPORTAR CSV POWERBI ─────────────────────────────────────────────────────

@task(name="exportar_csv_powerbi")
def exportar_csv_powerbi(
    db_path: Path = DB_PATH,
    output_csv: Optional[Path] = None,
    paises_iso_path: Path = PATH_PAISES_ISO,
) -> Path:
    """
    Gera o CSV de marcas de segurança para o PowerBI a partir do banco.
    """
    logger = get_run_logger()
    output_csv = Path(output_csv) if output_csv else DB_PATH.parent / "Marcas_de_seguranca.csv"

    iso_map: dict = {}
    paises_iso_path = Path(paises_iso_path)
    if paises_iso_path.exists():
        with open(paises_iso_path, "r", encoding="utf-8") as f:
            for entry in json.load(f):
                code = entry.get("alpha-3")
                if code:
                    iso_map[code] = entry.get("nome", code)

    def iso_to_name(code: str) -> str:
        return iso_map.get(code, code)

    conn = _connect(db_path)
    cur = conn.cursor()
    docs = cur.execute("SELECT id, country, type, subtype, model FROM DOCUMENT_ID").fetchall()
    rows = []

    for doc_id, country, doc_type, subtype, year in docs:
        row = cur.execute(
            "SELECT metrics FROM EMBEDDINGS WHERE doc_id=? LIMIT 1", [doc_id]
        ).fetchone()

        layers: List[str] = []
        if row and row[0]:
            try:
                metrics = json.loads(row[0])
                raw_layers = metrics.get("LAYERS", [])
                for layer in raw_layers:
                    if layer == "VOID":
                        continue
                    clean = layer.replace("_OK", "")[2:].replace("_", " ").upper()
                    layers.append(clean)
            except (json.JSONDecodeError, TypeError):
                pass

        # Normaliza para 6 colunas
        while len(layers) < 6:
            layers.append(" ")

        rows.append([iso_to_name(country), country, year, *layers[:6]])

    conn.close()

    df = pd.DataFrame(
        rows,
        columns=["PAÍS", "CÓD", "ANO", "MARCA 1", "MARCA 2", "MARCA 3", "MARCA 4", "MARCA 5", "MARCA 6"],
    )
    df.to_csv(output_csv, index=False)
    logger.info(f"[DB] CSV PowerBI salvo em: {output_csv} ({len(df)} linhas)")
    return output_csv


# ─── CORRIGIR IMAGENS UV ──────────────────────────────────────────────────────

@task(name="corrigir_imgs_uv")
def corrigir_imgs_uv(
    input_dir: Path,
    output_dir: Path,
    resize_shape: tuple = UV_RESIZE_SHAPE,
) -> int:
    """
    Redimensiona e converte imagens para RGB (corrige dataset UV).
    Retorna a contagem de imagens processadas.
    """
    from PIL import Image as PILImage

    logger = get_run_logger()
    input_dir = Path(input_dir)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    processadas = 0

    for file_path in input_dir.iterdir():
        if not file_path.is_file():
            continue
        try:
            img = PILImage.open(file_path)
            if img.mode != "RGB":
                img = img.convert("RGB")
            img = img.resize(resize_shape)
            out_name = file_path.stem + ".jpg"
            img.save(output_dir / out_name, "JPEG")
            processadas += 1
        except Exception as e:
            logger.warning(f"[DB] Erro ao processar {file_path.name}: {e}")

    logger.info(f"[DB] {processadas} imagens UV corrigidas em '{output_dir}'.")
    return processadas
