"""
Tasks OCI: listar, baixar, deletar e fazer upload de artefatos no Object Storage.
"""
from __future__ import annotations

import io
import os
import queue
import re
import threading
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import oci
from oci.exceptions import ServiceError
from prefect import get_run_logger, task

from pipeline.config import (
    DOWNLOADS_DIR,
    DOWNLOADS_RETENCAO_DIAS,
    LIST_INVALIDOS,
    LIST_SEM_CAMADAS,
    LISTS_DIR,
    NUM_THREADS_FACTOR,
    OCI_BUCKET,
    OCI_CONFIG,
    OCI_NAMESPACE,
)

# Prefixo Alpha-3 válido: 3 letras maiúsculas seguidas de "_" (mesma regra de
# `validation_tasks.identificar_artefatos_invalidos`). Classificar aqui, item
# a item, à medida que cada página chega do OCI, evita ter que materializar
# a lista inteira do bucket em RAM só para depois separar válidos/inválidos
# numa segunda passada (chegava a triplicar a memória em buckets grandes).
_REGEX_ARTEFATO_VALIDO = re.compile(r"^[A-Z]{3}_")

# Tamanho do lote de artefatos inválidos acumulados antes de disparar uma
# exclusão no bucket (quando `deletar_invalidos=True`) — "pagina" a deleção
# em vez de esperar varrer o bucket inteiro para só então deletar tudo de uma vez.
_LOTE_DELECAO_INVALIDOS = 2000

# Quantos bytes finais do ZIP ler via Range-GET para achar o índice central
# (EOCD + central directory) sem baixar o arquivo inteiro. Suficiente para
# arquivos com poucas entradas (caso típico: 3 BMPs Wh/Uv/Ir); se não bastar,
# `_camadas_no_zip_remoto` simplesmente desiste (retorna None) e o worker cai
# no download completo normal — nunca perde um artefato válido por causa
# dessa checagem.
_RANGE_PEEK_BYTES = 262_144  # 256 KB


def _make_client() -> oci.object_storage.ObjectStorageClient:
    return oci.object_storage.ObjectStorageClient(
        OCI_CONFIG,
        timeout=(30, 300),  # (connect_timeout_s, read_timeout_s)
    )


def _namespace() -> str:
    if OCI_NAMESPACE:
        return OCI_NAMESPACE
    return _make_client().get_namespace().data


# ─── LISTAR ───────────────────────────────────────────────────────────────────

@task(name="listar_todos_artefatos", retries=3, retry_delay_seconds=10)
def listar_todos_artefatos(
    bucket: str = OCI_BUCKET,
    prefix: str = "",
    desde: Optional[str] = None,
    deletar_invalidos: bool = False,
) -> List[str]:
    """
    Lista todos os objetos do bucket e retorna os nomes VÁLIDOS
    (prefixo Alpha-3, ex: "BRA_..."). Retorna já filtrado — artefatos com
    prefixo inválido são registrados em `LIST_INVALIDOS` e, se
    `deletar_invalidos=True`, removidos do bucket em lotes à medida que são
    encontrados.

    Processa o bucket em PÁGINAS (a paginação nativa do OCI via
    `next_start_with`) e classifica cada objeto válido/inválido na hora,
    em vez de acumular a lista inteira do bucket e só depois separar numa
    segunda passada — evita manter 2-3 cópias da mesma lista gigante em RAM
    ao mesmo tempo (bucket grande = pico de memória → risco de travar a
    máquina). A exclusão de inválidos também é "picotada" em lotes de
    `_LOTE_DELECAO_INVALIDOS` itens, em vez de esperar varrer o bucket
    inteiro para só então deletar tudo de uma vez.

    Se `desde` for informado (timestamp UTC no formato 'YYYY-MM-DD HH:MM:SS',
    o mesmo formato produzido por CURRENT_TIMESTAMP do SQLite), filtra e
    retorna só os artefatos cujo `timeCreated` no bucket seja posterior a
    essa data — evita varrer/reprocessar o bucket inteiro a cada execução,
    olhando só para o que foi enviado depois do último corte (ex: última vez
    que algo foi treinado/cadastrado no banco — ver `obter_data_corte()` em
    `pipeline/tasks/db_tasks.py`).

    Passe `desde=None` (padrão) para uma varredura completa — é o que
    acontece automaticamente também se `desde` não puder ser interpretado.
    """
    logger = get_run_logger()
    client = _make_client()
    ns = _namespace()
    validos: List[str] = []
    start: Optional[str] = None

    desde_dt: Optional[datetime] = None
    if desde:
        try:
            desde_dt = datetime.strptime(desde, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        except ValueError:
            logger.warning(f"[OCI] Não foi possível interpretar 'desde'={desde!r}; ignorando filtro de data.")

    ignorados_por_data = 0
    total_invalidos = 0
    total_removidos = 0
    lote_invalidos: List[str] = []

    LISTS_DIR.mkdir(parents=True, exist_ok=True)
    with open(LIST_INVALIDOS, "w", encoding="utf-8") as f_invalidos:
        while True:
            kwargs = {"prefix": prefix, "start": start}
            if desde_dt is not None:
                kwargs["fields"] = "timeCreated"
            resp = client.list_objects(ns, bucket, **kwargs)
            for obj in resp.data.objects:
                if desde_dt is not None and obj.time_created is not None and obj.time_created <= desde_dt:
                    ignorados_por_data += 1
                    continue
                nome = obj.name
                if _REGEX_ARTEFATO_VALIDO.match(nome.strip()):
                    validos.append(nome)
                else:
                    total_invalidos += 1
                    f_invalidos.write(nome + "\n")
                    if deletar_invalidos:
                        lote_invalidos.append(nome)
                        if len(lote_invalidos) >= _LOTE_DELECAO_INVALIDOS:
                            total_removidos += deletar_artefatos(nomes=lote_invalidos)
                            lote_invalidos = []
            if resp.data.next_start_with:
                start = resp.data.next_start_with
            else:
                break

        if deletar_invalidos and lote_invalidos:
            total_removidos += deletar_artefatos(nomes=lote_invalidos)
            lote_invalidos = []

    if desde_dt is not None:
        logger.info(
            f"[OCI] {len(validos)} artefato(s) válido(s) novo(s) desde {desde} "
            f"({ignorados_por_data} anterior(es) ao corte foram ignorados) no bucket '{bucket}'."
        )
    else:
        logger.info(f"[OCI] {len(validos)} artefatos válidos listados no bucket '{bucket}'.")

    if total_invalidos:
        msg = f"[OCI] {total_invalidos} artefato(s) com prefixo inválido"
        if deletar_invalidos:
            msg += f" — {total_removidos} removido(s) do bucket."
        else:
            msg += f" (não removidos — registrados em {LIST_INVALIDOS})."
        logger.info(msg)

    return validos



@task(name="listar_por_filtro", retries=3, retry_delay_seconds=10)
def listar_por_filtro(
    paises: List[str],
    erros: List[str],
    bucket: str = OCI_BUCKET,
) -> List[str]:
    """
    Lista artefatos filtrados por países e códigos de erro.
    Usa prefix por país para filtrar no servidor OCI (evita varrer 465k objetos por país).
    """
    import re

    logger = get_run_logger()
    client = _make_client()
    ns = _namespace()

    erro_pattern = "|".join([f"_Err_{e}_" for e in erros]) if erros else ".*"
    regex_erro = re.compile(erro_pattern)

    filtrados: List[str] = []
    prefixes = [f"{p}_" for p in paises] if paises else [""]

    for prefix in prefixes:
        start: Optional[str] = None
        while True:
            resp = client.list_objects(ns, bucket, prefix=prefix, start=start)
            for obj in resp.data.objects:
                if regex_erro.search(obj.name):
                    filtrados.append(obj.name)
            if resp.data.next_start_with:
                start = resp.data.next_start_with
            else:
                break

    # Log detalhado só em DEBUG — quem chama isso por país (`processar_pais`)
    # já anuncia o resultado numa linha própria em INFO logo em seguida;
    # manter os dois em INFO duplicava a mesma contagem duas vezes seguidas.
    logger.debug(f"[OCI] Filtro países={paises} erros={erros} → {len(filtrados)} artefato(s).")
    return filtrados


# ─── BAIXAR ───────────────────────────────────────────────────────────────────

def _camadas_no_zip_bytes(data: bytes) -> Optional[bool]:
    """
    Recebe os bytes finais de um ZIP (onde fica o índice central) e retorna:
      - True  → contém BMP das 3 camadas obrigatórias (Wh, Uv, Ir)
      - False → ZIP válido, mas falta pelo menos uma camada
      - None  → não deu para decidir (índice central fora do trecho lido,
                ZIP corrompido/vazio, etc.) — quem chamar deve baixar
                normalmente em caso de dúvida, nunca descartar às cegas.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(data), "r") as zf:
            nomes = zf.namelist()
            if not nomes:
                return None
            # Usa o mesmo detector de `validation_tasks` (import local pra não
            # criar dependência de import no topo do módulo). Antes era um
            # substring solto — ver comentário em `_RE_CAMADAS` sobre o falso
            # positivo com IRQ/IRN/IRL ("ir") e TUV ("uv").
            from pipeline.tasks.validation_tasks import detectar_camadas_em_nomes

            camadas = detectar_camadas_em_nomes(nomes)
            return all(camadas.values())
    except zipfile.BadZipFile:
        return None
    except Exception:
        return None


def _camadas_no_zip_remoto(client, ns: str, bucket: str, nome: str) -> Optional[bool]:
    """
    Faz um Range-GET só com os últimos `_RANGE_PEEK_BYTES` do objeto (onde fica
    o índice central do ZIP) para checar se tem Wh/Uv/Ir SEM baixar o arquivo
    inteiro. Retorna None se não for possível decidir (nesse caso o chamador
    deve seguir com o download completo normalmente — é só uma otimização de
    tempo/banda, nunca deve fazer perder um artefato válido).
    """
    try:
        resp = client.get_object(ns, bucket, nome, range=f"bytes=-{_RANGE_PEEK_BYTES}")
        data = resp.data.content
        if not data:
            return None
        return _camadas_no_zip_bytes(data)
    except Exception:
        return None


def _worker_download(
    bucket: str,
    ns: str,
    base_dir: Path,
    q: queue.Queue,
    max_retries: int = 3,
    retry_delay: float = 5.0,
    pular_existentes: bool = True,
    pulados: Optional[list] = None,
    pulados_lock: Optional[threading.Lock] = None,
    pular_sem_camadas: bool = True,
    sem_camadas: Optional[list] = None,
    sem_camadas_lock: Optional[threading.Lock] = None,
    sem_camadas_nomes: Optional[list] = None,
    falhas: Optional[list] = None,
    falhas_lock: Optional[threading.Lock] = None,
) -> None:
    import time

    client = _make_client()
    while True:
        nome = q.get()
        if nome is None:
            break
        try:
            sigla = nome[:3]
            # Evita criar subdiretório duplicado quando base_dir já aponta para a pasta do país.
            if base_dir.name.upper() == sigla.upper():
                pasta = base_dir
            else:
                pasta = base_dir / sigla
            pasta.mkdir(parents=True, exist_ok=True)
            destino = pasta / os.path.basename(nome)

            # Já baixado numa execução anterior (arquivo local não vazio) —
            # pula. Evita rebaixar o bucket inteiro a cada execução do
            # pipeline; só o que é genuinamente novo precisa vir de novo.
            if pular_existentes and destino.exists() and destino.stat().st_size > 0:
                if pulados is not None and pulados_lock is not None:
                    with pulados_lock:
                        pulados[0] += 1
                continue

            # Antes de baixar o ZIP inteiro, dá uma espiada remota (Range-GET
            # só no final do arquivo, onde fica o índice central do ZIP) para
            # checar se as 3 camadas obrigatórias (Wh/Uv/Ir) estão presentes.
            # Se der pra decidir com certeza que falta camada, pula o
            # download completo (economiza banda/tempo). Se não der pra
            # decidir (None), segue o fluxo normal e baixa — `validar_zips`
            # continua como rede de segurança depois.
            if pular_sem_camadas:
                completo = _camadas_no_zip_remoto(client, ns, bucket, nome)
                if completo is False:
                    if sem_camadas is not None and sem_camadas_lock is not None:
                        with sem_camadas_lock:
                            sem_camadas[0] += 1
                            if sem_camadas_nomes is not None:
                                sem_camadas_nomes.append(nome)
                    continue

            for attempt in range(1, max_retries + 1):
                try:
                    get_obj = client.get_object(ns, bucket, nome)
                    with open(destino, "wb") as f:
                        for chunk in get_obj.data.raw.stream(1024 * 1024, decode_content=False):
                            f.write(chunk)
                    break  # sucesso
                except ServiceError as e:
                    if e.status == 404:
                        break  # arquivo não existe, não adianta retry
                    if attempt < max_retries:
                        if destino.exists():
                            destino.unlink()
                        time.sleep(retry_delay)
                    else:
                        raise
                except Exception:
                    if destino.exists():
                        destino.unlink()
                    if attempt < max_retries:
                        time.sleep(retry_delay)
                    else:
                        raise
        except Exception as e:
            # Falha definitiva: o arquivo é ignorado para não bloquear a fila,
            # mas NÃO some do log. Não dá pra chamar get_run_logger() aqui —
            # o contexto do Prefect não é propagado para threads cruas — então
            # a falha é registrada na lista compartilhada e `baixar_artefatos`
            # a reporta depois do join(), já com a tag do país.
            if falhas is not None and falhas_lock is not None:
                with falhas_lock:
                    falhas.append((nome, f"{type(e).__name__}: {e}"))
        finally:
            q.task_done()


@task(name="baixar_artefatos", retries=2, retry_delay_seconds=30)
def baixar_artefatos(
    nomes: List[str],
    destino: Path = DOWNLOADS_DIR,
    bucket: str = OCI_BUCKET,
    pular_existentes: bool = True,
    pular_sem_camadas: bool = True,
) -> Path:
    """
    Baixa uma lista de artefatos do bucket para o diretório local.

    Por padrão (`pular_existentes=True`), arquivos que já existem localmente
    (não vazios) são pulados — evita rebaixar o bucket inteiro a cada
    execução do pipeline. Use `pular_existentes=False` para forçar um
    re-download completo (ex: suspeita de arquivo corrompido/desatualizado).

    Por padrão também (`pular_sem_camadas=True`), antes de baixar cada ZIP
    inteiro é feita uma espiada remota (Range-GET só no final do arquivo)
    para checar se as 3 camadas obrigatórias (Wh/Uv/Ir) estão presentes —
    se não estiverem, o download é pulado (o artefato de qualquer forma
    seria descartado depois por `validar_zips`, então evita gastar
    banda/tempo baixando o que já se sabe que vai ser jogado fora). Em caso
    de dúvida (não deu pra ler o índice do ZIP no trecho baixado), sempre
    baixa por completo — nunca descarta um artefato só por causa dessa
    checagem.

    Artefatos em quarentena (`pipeline/tasks/quarentena.py`) são descartados
    antes de entrar na fila: são capturas já julgadas inaproveitáveis, e sem
    esse filtro voltariam a ser baixadas em toda execução.
    """
    logger = get_run_logger()
    ns = _namespace()
    num_threads = (os.cpu_count() or 2) * NUM_THREADS_FACTOR
    q: queue.Queue = queue.Queue()

    # Filtro de quarentena: lê o registro uma única vez para a lista inteira.
    from pipeline.tasks.quarentena import filtrar as _filtrar_quarentena

    separado = _filtrar_quarentena(nomes)
    if separado["em_quarentena"]:
        logger.info(
            "[OCI] %d artefato(s) em quarentena ignorado(s) (descartados "
            "anteriormente — ver lists/artefatos_quarentena.json).",
            len(separado["em_quarentena"]),
        )
    nomes = separado["liberados"]

    for nome in nomes:
        q.put(nome)

    pulados = [0]
    pulados_lock = threading.Lock()
    sem_camadas = [0]
    sem_camadas_lock = threading.Lock()
    sem_camadas_nomes: List[str] = []
    falhas: List[tuple] = []
    falhas_lock = threading.Lock()
    threads = [
        threading.Thread(
            target=_worker_download,
            args=(bucket, ns, destino, q),
            kwargs={
                "pular_existentes": pular_existentes,
                "pulados": pulados,
                "pulados_lock": pulados_lock,
                "pular_sem_camadas": pular_sem_camadas,
                "sem_camadas": sem_camadas,
                "sem_camadas_lock": sem_camadas_lock,
                "sem_camadas_nomes": sem_camadas_nomes,
                "falhas": falhas,
                "falhas_lock": falhas_lock,
            },
            daemon=True,
        )
        for _ in range(num_threads)
    ]
    for t in threads:
        t.start()
    q.join()
    for _ in threads:
        q.put(None)
    for t in threads:
        t.join()

    baixados = len(nomes) - pulados[0] - sem_camadas[0] - len(falhas)
    tag = destino.name if destino.name else "OCI"
    logger.info(
        f"[{tag}] Download concluído: {baixados} baixado(s), "
        f"{pulados[0]} já existente(s) (pulado(s)), "
        f"{sem_camadas[0]} sem camada Wh/Uv/Ir (detectado remotamente, pulado(s)), "
        f"{len(falhas)} falha(s)."
    )

    # Antes, um download que estourasse todas as tentativas era engolido por um
    # `except: pass` e ainda entrava na conta de "baixado" — o log dizia que
    # tudo tinha ido bem enquanto o arquivo simplesmente não existia no disco.
    if falhas:
        _LIMITE_DETALHE = 10
        for nome, erro in falhas[:_LIMITE_DETALHE]:
            logger.warning(f"[{tag}] Falha ao baixar '{nome}': {erro}")
        if len(falhas) > _LIMITE_DETALHE:
            logger.warning(
                f"[{tag}] ... e mais {len(falhas) - _LIMITE_DETALHE} falha(s) "
                f"do mesmo tipo (detalhe completo em nível DEBUG)."
            )
            for nome, erro in falhas[_LIMITE_DETALHE:]:
                logger.debug(f"[{tag}] Falha ao baixar '{nome}': {erro}")

    if sem_camadas_nomes:
        LISTS_DIR.mkdir(parents=True, exist_ok=True)
        with open(LIST_SEM_CAMADAS, "a", encoding="utf-8") as f:
            for nome in sem_camadas_nomes:
                f.write(nome + "\n")
    return destino


@task(name="baixar_por_string", retries=2, retry_delay_seconds=30)
def baixar_por_string(
    termo: str,
    destino: Path = DOWNLOADS_DIR,
    bucket: str = OCI_BUCKET,
) -> List[Path]:
    """Baixa todos os objetos cujo basename contenha `termo` (case-insensitive)."""
    logger = get_run_logger()
    client = _make_client()
    ns = _namespace()
    termo_lc = termo.lower()
    dest = Path(destino)
    dest.mkdir(parents=True, exist_ok=True)

    baixados: List[Path] = []
    next_start: Optional[str] = None
    total = 0

    while True:
        resp = client.list_objects(
            namespace_name=ns,
            bucket_name=bucket,
            start=next_start,
            fields="name,size,timeCreated",
        )
        objetos = resp.data.objects or []
        if not objetos and not resp.data.next_start_with:
            break

        for o in objetos:
            total += 1
            base = os.path.basename(o.name)
            if termo_lc in base.lower():
                caminho = dest.joinpath(*o.name.split("/"))
                caminho.parent.mkdir(parents=True, exist_ok=True)
                r = client.get_object(ns, bucket, o.name)
                with open(caminho, "wb") as f:
                    for chunk in r.data.raw.stream(1024 * 1024, decode_content=False):
                        f.write(chunk)
                baixados.append(caminho)

        if resp.data.next_start_with:
            next_start = resp.data.next_start_with
        else:
            break

    logger.info(f"[OCI] Listados: {total} | Baixados ('{termo}'): {len(baixados)}")
    return baixados


# ─── DELETAR ──────────────────────────────────────────────────────────────────

def _worker_delete(bucket: str, ns: str, q: queue.Queue) -> None:
    client = _make_client()
    while True:
        nome = q.get()
        if nome is None:
            break
        try:
            client.delete_object(ns, bucket, nome)
        except ServiceError as e:
            if e.status != 404:
                raise
        finally:
            q.task_done()


@task(name="deletar_artefatos", retries=2, retry_delay_seconds=15)
def deletar_artefatos(
    nomes: List[str],
    bucket: str = OCI_BUCKET,
) -> int:
    """Deleta uma lista de artefatos do bucket. Retorna a contagem de deletados."""
    logger = get_run_logger()
    ns = _namespace()
    num_threads = (os.cpu_count() or 2) * NUM_THREADS_FACTOR
    q: queue.Queue = queue.Queue()

    for nome in nomes:
        q.put(nome)

    threads = [
        threading.Thread(target=_worker_delete, args=(bucket, ns, q), daemon=True)
        for _ in range(num_threads)
    ]
    for t in threads:
        t.start()
    q.join()
    for _ in threads:
        q.put(None)
    for t in threads:
        t.join()

    logger.info(f"[OCI] {len(nomes)} artefatos deletados do bucket '{bucket}'.")
    return len(nomes)


# ─── LIMPEZA LOCAL ─────────────────────────────────────────────────────────────

@task(name="limpar_downloads_antigos")
def limpar_downloads_antigos(
    downloads_dir: Path = DOWNLOADS_DIR,
    dias_retencao: int = DOWNLOADS_RETENCAO_DIAS,
) -> dict:
    """
    Apaga ZIPs em `downloads_dir` com mais de `dias_retencao` dias desde o
    download (mtime do arquivo) — libera espaço em disco automaticamente a
    cada execução, sem risco de apagar algo que um dev ainda precise pra
    gerar o rascunho de anotação: `_extrair_canais_do_mesmo_zip` (em
    pipeline/api/server.py) lê o ZIP bruto direto de `downloads_dir` como
    fallback quando o documento ainda não foi curado em
    marcas_selecionadas_*_ano. O prazo de retenção existe justamente pra dar
    tempo real desse fluxo manual acontecer antes do arquivo bruto sumir.

    Só ZIPs já validados continuam em `downloads_dir` (os inválidos já são
    apagados na hora por `validar_zips`), então qualquer arquivo aqui é
    seguro de reter — só falta o prazo passar.
    """
    logger = get_run_logger()
    downloads_dir = Path(downloads_dir)
    if not downloads_dir.exists():
        return {"removidos": 0, "gb_liberados": 0.0}

    limite_ts = datetime.now().timestamp() - (dias_retencao * 86400)
    removidos = 0
    bytes_liberados = 0
    for zip_path in downloads_dir.rglob("*.zip"):
        try:
            stat = zip_path.stat()
            if stat.st_mtime < limite_ts:
                bytes_liberados += stat.st_size
                zip_path.unlink()
                removidos += 1
        except OSError:
            continue

    gb_liberados = bytes_liberados / (1024 ** 3)
    if removidos:
        logger.info(
            f"[OCI] Limpeza de downloads: {removidos} ZIP(s) com mais de {dias_retencao} dia(s) "
            f"removido(s), {gb_liberados:.2f} GB liberado(s)."
        )
    else:
        logger.info(f"[OCI] Limpeza de downloads: nenhum ZIP com mais de {dias_retencao} dia(s) encontrado.")
    return {"removidos": removidos, "gb_liberados": round(gb_liberados, 2)}


# ─── UPLOAD ───────────────────────────────────────────────────────────────────

@task(name="upload_banco", retries=3, retry_delay_seconds=15)
def upload_banco(
    db_path: Path,
    bucket: str = OCI_BUCKET,
) -> None:
    """Faz upload do banco SQLite para o bucket OCI usando streaming (sem carregar na RAM)."""
    logger = get_run_logger()
    client = _make_client()
    ns = _namespace()
    db_path = Path(db_path)
    object_name = db_path.name
    content_length = db_path.stat().st_size

    with open(db_path, "rb") as f:
        resp = client.put_object(ns, bucket, object_name, f, content_length=content_length)
    logger.info(f"[OCI] Banco '{object_name}' enviado ({content_length:,} bytes). Status: {resp.status}")
