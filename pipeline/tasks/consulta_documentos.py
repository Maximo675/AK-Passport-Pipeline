"""
Consulta de documentos de viagem no PRADO
(Public Register of Authentic travel and identity Documents Online)
Conselho da União Europeia — https://www.consilium.europa.eu/prado/en/

Fluxo:
  1. Verifica cache local (JSON).  Se país já foi consultado, retorna do cache.
  2. Usa Playwright (headless Chromium) para contornar a proteção JS do PRADO.
  3. Salva resultado no cache para uso offline e execuções futuras.

Pré-requisito (uma vez por máquina):
  pip install playwright
  playwright install chromium

Codes de tipo de documento no PRADO:
  AO = Passaporte ordinário
  AE = Passaporte de emergência
  AI = Carteira de identidade
  AV = Visto
  AR = Autorização de residência
  AT = Título de viagem (refugiados / apátridas)
"""
from __future__ import annotations

import json
import logging
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from prefect import get_run_logger, task
from prefect.cache_policies import NO_CACHE

from pipeline.config import PATH_PRADO_CACHE, PRADO_HEADLESS

# Argumentos de lançamento e init-script que reduzem (não eliminam) os sinais
# mais óbvios de automação que bot-checks costumam checar (navigator.webdriver,
# flag de "controlado por automação"). Não resolve o problema de fundo do
# WebGL/SwiftShader em ambientes sem GPU real — ver comentário em
# PRADO_HEADLESS (pipeline/config.py) — mas é best-effort barato de manter.
_STEALTH_ARGS = ["--disable-blink-features=AutomationControlled"]
_STEALTH_INIT_SCRIPT = (
    "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
)

_log = logging.getLogger(__name__)

PRADO_BASE = "https://www.consilium.europa.eu/prado/en"

# Mapeamento de códigos de tipo de documento PRADO → descrição em PT-BR
PRADO_TIPO_MAP: Dict[str, str] = {
    "AO": "Passaporte Ordinário",
    "AE": "Passaporte de Emergência",
    "AI": "Carteira de Identidade",
    "AV": "Visto",
    "AR": "Autorização de Residência",
    "AT": "Título de Viagem",
    "AS": "Documento Especial",
    "AC": "Cartão Consular",
    "AF": "Passaporte para Funcionários",
    "AD": "Passaporte Diplomático",
    "AP": "Passaporte de Serviço",
}

# Regex para extrair ano de vigência da descrição do documento
_RE_ANO = re.compile(r"\b(19|20)\d{2}\b")


# ─── CACHE LOCAL ──────────────────────────────────────────────────────────────

def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.is_file():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            _log.warning("[PRADO] Cache corrompido, ignorado: %s", exc)
    return {}


def _save_cache(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


# ─── PLAYWRIGHT — SCRAPER ─────────────────────────────────────────────────────

def _playwright_disponivel() -> bool:
    try:
        import playwright  # noqa: F401
        return True
    except ImportError:
        return False


_CONTEXTO_KWARGS = dict(
    user_agent=(
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    locale="pt-BR",
)


def _abrir_contexto(pw, headless: bool):
    """
    Abre um contexto de navegador para o PRADO e devolve `(contexto, fechar)`.

    ESTRATÉGIA (revisada 2026-07-30). O bot-check do PRADO não é contornável
    por disfarce: foi testado ao vivo com Chromium headless, Chromium com
    janela visível + stealth patches, e Chrome real (`channel="chrome"`) —
    todos travam no "Checking your browser". Só passa num Chrome comum
    controlado manualmente. Ou seja, o alvo da detecção é a automação em si.
    Insistir em stealth tem retorno decrescente.

    A abordagem que sobra, e que é honesta sobre o problema: passar a
    verificação UMA VEZ com intervenção humana e REAPROVEITAR a sessão. Para
    isso usamos `launch_persistent_context` com um diretório de perfil fixo
    (PRADO_USER_DATA_DIR) — cookies e localStorage persistem em disco entre
    execuções, então o desafio idealmente não reaparece.

    Se o perfil ainda não existe, cai no comportamento antigo (contexto
    efêmero). Não melhora nada, mas também não quebra: o pipeline segue
    tolerando PRADO inacessível (cache/fallback IA-web).

    Returns:
        (contexto, fechar) — `fechar()` encerra tudo que foi aberto aqui.
    """
    from pipeline.config import PRADO_USER_DATA_DIR

    perfil = Path(PRADO_USER_DATA_DIR)
    if perfil.is_dir():
        _log.info("[PRADO] Usando perfil persistente: %s", perfil)
        ctx = pw.chromium.launch_persistent_context(
            str(perfil),
            headless=headless,
            args=_STEALTH_ARGS,
            **_CONTEXTO_KWARGS,
        )
        ctx.add_init_script(_STEALTH_INIT_SCRIPT)
        return ctx, ctx.close

    _log.warning(
        "[PRADO] Perfil persistente não encontrado em %s — usando contexto "
        "efêmero. O bot-check provavelmente vai bloquear. Rode "
        "`python scripts/autenticar_prado.py` uma vez para criar o perfil.",
        perfil,
    )
    browser = pw.chromium.launch(headless=headless, args=_STEALTH_ARGS)
    ctx = browser.new_context(**_CONTEXTO_KWARGS)
    ctx.add_init_script(_STEALTH_INIT_SCRIPT)
    return ctx, browser.close


def _scrape_prado(alpha3: str, page=None) -> Optional[List[Dict[str, Any]]]:
    """
    Usa Playwright para extrair a lista de documentos de um país no PRADO.

    Args:
        alpha3: Sigla Alpha-3 do país.
        page:   Página do Playwright já aberta, opcional. Quando fornecida
                (chamada em lote — ver `enriquecer_paises_novos`), reaproveita
                o MESMO navegador/contexto entre vários países em vez de abrir
                um novo a cada chamada. Isso importa porque o PRADO tem um
                bot-check (Cloudflare/GSC) na primeira visita: com um
                navegador por país, um lote de N países dispara N desafios
                anti-bot seguidos vindos do mesmo IP — exatamente o padrão que
                sistemas anti-bot costumam sinalizar. Reaproveitando o mesmo
                contexto (mesmo cookie de sessão), o desafio só precisa ser
                resolvido uma vez por lote. Se None (uso avulso, ex: testes),
                abre e fecha um navegador só pra essa chamada, como antes.

    Retorna:
        Lista de dicts com dados do documento, ou None se Playwright não
        estiver instalado, ou lista vazia se o país não existir no PRADO.
    """
    if not _playwright_disponivel():
        _log.warning(
            "[PRADO] Playwright não instalado. Para habilitar a consulta automática execute:\n"
            "  pip install playwright\n"
            "  playwright install chromium"
        )
        return None

    from playwright.sync_api import TimeoutError as PWTimeout, sync_playwright

    documentos: List[Dict[str, Any]] = []
    _dono_do_navegador = page is None
    _pw = None
    _fechar = None

    try:
        if _dono_do_navegador:
            _pw = sync_playwright().start()
            ctx, _fechar = _abrir_contexto(_pw, headless=PRADO_HEADLESS)
            page = ctx.new_page()

        # ── Passo 1: home do PRADO (passa o bot-check JS do Cloudflare/GSC) ──
        # Confirmado ao vivo (2026-07): TODA navegação nova pro domínio (não
        # só a home) passa primeiro por uma página interina "Checking your
        # browser before accessing a GSC Managed Website", que se auto-
        # redireciona pro conteúdo real via JS depois de alguns segundos.
        # "networkidle" nunca resolve aqui (scripts de analytics/tracking
        # batendo em loop de fundo). "load" sozinho resolve rápido demais:
        # o evento `load` dispara pra essa página INTERINA, antes do
        # redirect — então `page.goto` retorna com o HTML do desafio, sem
        # nenhum documento pra extrair (foi exatamente o bug observado:
        # 0 documentos extraídos, sem erro nem timeout). Por isso, depois do
        # `load`, esperamos explicitamente o texto do desafio desaparecer.
        # Repetido tanto na home quanto na página do país porque, numa
        # sessão/contexto novo, o desafio pode aparecer nas duas.
        def _esperar_bot_check(timeout_ms: int = 15_000) -> None:
            try:
                page.wait_for_function(
                    "() => !document.body || "
                    "!document.body.innerText.includes('Checking your browser')",
                    timeout=timeout_ms,
                )
            except PWTimeout:
                _log.warning(
                    "[PRADO] Bot-check (GSC) não confirmou resolução em %ds — "
                    "seguindo mesmo assim.",
                    timeout_ms // 1000,
                )

        try:
            page.goto(
                f"{PRADO_BASE}/prado-start-page.html",
                wait_until="domcontentloaded",
                timeout=20_000,
            )
            _esperar_bot_check()
        except PWTimeout:
            _log.warning("[PRADO] Timeout na home. Tentando continuar...")

        # ── Passo 2: página de listagem de documentos do país ────────────
        # Confirmado navegando o site de verdade (2026-07): a URL correta
        # tem o segmento "prado-documents/" no meio e termina em
        # "all/docs-all.html" (lista todos os documentos do país, de
        # todas as categorias, numa página só). A URL antiga
        # ("{PRADO_BASE}/{alpha3}/index.html") não existe — resultava em
        # página de erro do navegador, então _scrape_prado sempre
        # retornava None/vazio, mesmo com Playwright funcionando.
        country_url = f"{PRADO_BASE}/prado-documents/{alpha3}/all/docs-all.html"
        try:
            resp = page.goto(country_url, wait_until="domcontentloaded", timeout=20_000)
            _esperar_bot_check()
        except PWTimeout:
            _log.warning("[PRADO] Timeout ao carregar país '%s'.", alpha3)
            return None

        if resp and resp.status == 404:
            _log.info("[PRADO] País '%s' não encontrado no PRADO (404).", alpha3)
            return []

        # ── Passo 3: extrai links de documentos ──────────────────────────
        # PRADO lista os documentos como links <a href="COM-AO-01001.html">
        # Tenta múltiplos seletores para robustez contra mudanças de layout.
        seletores = [
            f"a[href*='{alpha3}-']",
            "table.toc a",
            ".prado-document-list a",
            "ul.document-list a",
            "a[href$='.html']:not([href*='index'])",
        ]

        links_encontrados = []
        for sel in seletores:
            candidatos = page.query_selector_all(sel)
            if candidatos:
                links_encontrados = candidatos
                break

        for link in links_encontrados:
            href = (link.get_attribute("href") or "").strip()
            texto = (link.inner_text() or "").strip()

            # Garante que é um documento do próprio país (ex: COM-AO-01001.html)
            codigo_match = re.search(
                rf"({re.escape(alpha3)}-[A-Z]{{2}}-\d+)", href, re.IGNORECASE
            )
            if not codigo_match:
                continue

            codigo = codigo_match.group(1).upper()
            tipo_code = codigo.split("-")[1] if len(codigo.split("-")) >= 2 else "??"
            tipo_desc = PRADO_TIPO_MAP.get(tipo_code, f"Tipo {tipo_code}")

            # LIMITAÇÃO CONHECIDA (2026-07): no layout atual do PRADO, o
            # texto do link é só "{codigo} - {DESCRIÇÃO}" (ex: "BRA-AO-06001
            # - PASSAPORTE"), sem ano — a data ("First Issued On: ...")
            # fica em outro elemento da página, fora do link. Por isso
            # ano_inicio/ano_fim ficam None na prática. Dá pra melhorar
            # isso depois lendo o texto ao redor do link via
            # page.evaluate (igual foi feito em consulta_edisontd.py),
            # mas não foi necessário pro objetivo atual (saber se o
            # documento existe e seu código).
            anos = _RE_ANO.findall(texto)
            ano_inicio = int(min(anos)) if anos else None
            ano_fim    = int(max(anos)) if len(anos) > 1 else None

            # Confirmado navegando o site de verdade (2026-07): a página
            # de detalhe do documento fica em /prado/en/{codigo}/index.html
            # (não "/prado/en/{alpha3}/{codigo}.html", que não existe).
            url_doc = (
                f"https://www.consilium.europa.eu/prado/en/{codigo}/index.html"
            )

            documentos.append({
                "codigo":       codigo,
                "tipo_code":    tipo_code,
                "tipo_desc":    tipo_desc,
                "descricao":    texto,
                "ano_inicio":   ano_inicio,
                "ano_fim":      ano_fim,
                "url":          url_doc,
            })

    except Exception as exc:
        _log.error("[PRADO] Erro inesperado ao consultar '%s': %s", alpha3, exc)
        return None
    finally:
        if _dono_do_navegador:
            if _fechar is not None:
                _fechar()
            if _pw is not None:
                _pw.stop()

    return documentos


# ─── TASKS PREFECT ────────────────────────────────────────────────────────────

@task(
    name="consultar_pais_prado",
    retries=2,
    retry_delay_seconds=20,
    # O parâmetro `page` (Playwright Page, usado no modo em lote — ver
    # `enriquecer_paises_novos`) não é serializável/hasheável. Sem NO_CACHE,
    # o Prefect tenta computar uma chave de cache a partir de TODOS os
    # parâmetros da task (incluindo `page`) e falha com um traceback grande
    # e assustador toda vez ("Unable to serialize... Page", "cannot pickle
    # '_WaitHandleFuture'") — inofensivo (ele só desiste de cachear e segue),
    # mas polui o log real a cada país e mascara erros de verdade.
    # Cache aqui nunca fez sentido de qualquer forma (o cache real é o JSON
    # em PATH_PRADO_CACHE, cuidado à parte por _load_cache/_save_cache).
    cache_policy=NO_CACHE,
)
def consultar_pais_prado(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
    page=None,
) -> Dict[str, Any]:
    """
    Consulta o PRADO para um país e retorna seus documentos conhecidos.
    Armazena resultado em cache local JSON.

    Args:
        alpha3:             Sigla Alpha-3 do país (ex: "COM" para Comores).
        cache_path:         Caminho do JSON de cache. None = usa PATH_PRADO_CACHE.
        forcar_atualizacao: Se True, ignora cache e refaz a consulta web.
        page:               Página do Playwright já aberta, opcional — repassada
                             pra `_scrape_prado` pra reaproveitar um navegador
                             compartilhado entre vários países (ver
                             `enriquecer_paises_novos`). None = comportamento
                             de sempre (abre/fecha navegador próprio).

    Returns:
        Dict com keys: alpha3, documentos, total, atualizado_em, fonte.
    """
    logger = get_run_logger()
    cache_path = Path(cache_path) if cache_path else PATH_PRADO_CACHE
    alpha3 = alpha3.upper().strip()

    cache = _load_cache(cache_path)

    if not forcar_atualizacao and alpha3 in cache:
        entrada = cache[alpha3]
        logger.info(
            "[PRADO] %s — cache (atualizado em %s): %d doc(s).",
            alpha3,
            str(entrada.get("atualizado_em", "?"))[:10],
            len(entrada.get("documentos", [])),
        )
        return entrada

    logger.info("[PRADO] %s — buscando online...", alpha3)
    documentos = _scrape_prado(alpha3, page=page)

    if documentos is None:
        logger.warning(
            "[PRADO] %s — falha na consulta web (Playwright indisponível ou PRADO inacessível).",
            alpha3,
        )
        return cache.get(
            alpha3,
            {"alpha3": alpha3, "documentos": [], "total": 0, "fonte": "nenhuma"},
        )

    entrada: Dict[str, Any] = {
        "alpha3":        alpha3,
        "documentos":    documentos,
        "total":         len(documentos),
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
        "fonte":         "prado",
    }

    # NÃO cacheia resultado vazio (corrigido 2026-07-30).
    #
    # Motivo: os países consultados aqui vêm de PAISES_PRADO, ou seja, são
    # países que SABEMOS ter cobertura no PRADO. Zero documentos para um deles
    # não é um fato sobre o país, é sintoma de consulta que não funcionou —
    # tipicamente o bot-check (ver xfail em tests/test_prado_edisontd_smoke.py),
    # que devolve a página do desafio sem nenhum link de documento. O scraper
    # não tem como distinguir isso de "página carregada, país sem documentos",
    # então retorna [] em ambos os casos.
    #
    # Cachear esse [] transformava uma falha temporária em permanente: na
    # execução de 2026-07-29 os 31 países europeus foram gravados com 0
    # documentos e, nas execuções seguintes, nunca mais eram consultados —
    # a cobertura europeia ficava zerada para sempre, mesmo que o PRADO
    # voltasse a responder. Agora um resultado vazio é tratado como
    # inconclusivo: não persiste, e a próxima execução tenta de novo.
    if not documentos:
        logger.warning(
            "[PRADO] %s — 0 documento(s). NÃO cacheado: país com cobertura "
            "conhecida no PRADO não deveria vir vazio, então isso é tratado "
            "como consulta inconclusiva (provável bot-check) e será tentado "
            "de novo na próxima execução.",
            alpha3,
        )
        return entrada

    cache[alpha3] = entrada
    _save_cache(cache_path, cache)

    logger.info("[PRADO] %s — %d documento(s) encontrado(s).", alpha3, len(documentos))
    return entrada


@task(name="enriquecer_paises_novos")
def enriquecer_paises_novos(
    paises_novos: List[str],
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = True,
    forcar_atualizacao: bool = False,
    atraso_entre_paises_s: float = 2.0,
) -> Dict[str, Any]:
    """
    Para cada país novo detectado no bucket, consulta o PRADO e retorna
    um resumo estruturado dos modelos de documentos conhecidos.

    Reaproveita UM ÚNICO navegador/contexto Playwright pra todo o lote, em
    vez de abrir um novo por país (ver `_scrape_prado`). Isso importa porque
    o PRADO tem um bot-check na primeira visita — com um navegador por país,
    um lote de N países dispara N desafios anti-bot seguidos vindos do mesmo
    IP, o que é exatamente o tipo de padrão que sistemas anti-bot vigiam. Com
    o contexto compartilhado, o desafio só é resolvido uma vez por lote. Um
    pequeno atraso (`atraso_entre_paises_s`) entre consultas reais (não entre
    hits de cache) reduz ainda mais esse padrão.

    Args:
        paises_novos:          Lista de siglas Alpha-3 (ex: ["COM", "SSD"]).
        cache_path:            Caminho do JSON de cache.
        apenas_passaportes:    Se True, filtra apenas documentos tipo AO/AE
                               (passaportes ordinários e de emergência).
        forcar_atualizacao:    Se True, ignora cache pra todos os países do lote.
        atraso_entre_paises_s: Pausa entre países que exigem consulta online
                               de verdade. 0 desativa a pausa.

    Returns:
        Dict alpha3 → resultado do PRADO.
    """
    logger = get_run_logger()

    if not paises_novos:
        logger.info("[PRADO] Nenhum país para consultar.")
        return {}

    logger.info(
        "[PRADO] Iniciando consulta para %d país(es): %s",
        len(paises_novos), ", ".join(paises_novos),
    )

    cp = Path(cache_path) if cache_path else PATH_PRADO_CACHE
    cache_atual = _load_cache(cp)

    def _precisa_rede(a: str) -> bool:
        return forcar_atualizacao or a.upper().strip() not in cache_atual

    resultados: Dict[str, Any] = {}
    total = len(paises_novos)

    # Só abre navegador se ao menos um país do lote realmente precisar de
    # consulta online — se tudo já está em cache, não há nenhum motivo pra
    # pagar o custo (nem o risco) de abrir um Chromium.
    algum_precisa_rede = any(_precisa_rede(a) for a in paises_novos)
    pw = None
    fechar = None
    ctx = None

    if algum_precisa_rede and _playwright_disponivel():
        from playwright.sync_api import sync_playwright

        pw = sync_playwright().start()
        ctx, fechar = _abrir_contexto(pw, headless=PRADO_HEADLESS)

    try:
        for i, alpha3 in enumerate(paises_novos, 1):
            precisa_rede = _precisa_rede(alpha3)
            page = ctx.new_page() if (ctx is not None and precisa_rede) else None
            try:
                resultado = consultar_pais_prado(
                    alpha3=alpha3,
                    cache_path=cache_path,
                    forcar_atualizacao=forcar_atualizacao,
                    page=page,
                )
            finally:
                if page is not None:
                    page.close()

            if apenas_passaportes:
                resultado = dict(resultado)
                resultado["documentos"] = [
                    d for d in resultado.get("documentos", [])
                    if d.get("tipo_code") in {"AO", "AE", "AF", "AD", "AP"}
                ]
                resultado["total"] = len(resultado["documentos"])

            resultados[alpha3] = resultado
            logger.info(
                "[PRADO] (%d/%d) %s — %d passaporte(s).",
                i, total, alpha3, resultado["total"],
            )

            # Pausa só após consultas reais (cache hit é instantâneo, não
            # precisa de espaçamento) e só se ainda houver país seguinte.
            if precisa_rede and i < total and atraso_entre_paises_s > 0:
                time.sleep(atraso_entre_paises_s + random.uniform(0, 1.0))
    finally:
        if fechar is not None:
            fechar()
        if pw is not None:
            pw.stop()

    com_docs = sum(1 for r in resultados.values() if r["total"] > 0)
    logger.info(
        "[PRADO] Consulta concluída: %d/%d países com passaportes encontrados.",
        com_docs, total,
    )
    return resultados


@task(name="listar_documentos_cache")
def listar_documentos_cache(
    alpha3: str,
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = False,
) -> List[Dict[str, Any]]:
    """
    Retorna os documentos PRADO de um país a partir do cache local,
    sem fazer nenhuma requisição web.
    """
    cache_path = Path(cache_path) if cache_path else PATH_PRADO_CACHE
    cache = _load_cache(cache_path)
    docs = cache.get(alpha3.upper(), {}).get("documentos", [])
    if apenas_passaportes:
        docs = [d for d in docs if d.get("tipo_code") in {"AO", "AE", "AF", "AD", "AP"}]
    return docs


@task(name="gerar_relatorio_prado")
def gerar_relatorio_prado(
    resultados: Dict[str, Any],
    output_path: Optional[Path] = None,
) -> Path:
    """
    Salva um relatório JSON com os modelos PRADO encontrados para os países novos.
    """
    from pipeline.config import REPORTS_DIR

    logger = get_run_logger()
    output_path = (
        Path(output_path) if output_path
        else REPORTS_DIR / "prado_paises_novos.json"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # MESCLA em vez de sobrescrever.
    #
    # POR QUE (bug encontrado em 2026-07-31): `full_pipeline` chama esta task
    # DUAS vezes na mesma execução — uma para os países novos da planilha e
    # outra para os países com modelo novo já cadastrados. Com `write_text` do
    # dict recebido, a segunda chamada apagava do relatório todos os países da
    # primeira. Como este arquivo é lido por `_anos_sugeridos_por_pais` para
    # montar a evidência do card, o efeito era card sem ano/fonte para os
    # países da primeira leva — sem nenhum erro em log.
    #
    # O relatório é um catálogo acumulativo por país, então mesclar por chave é
    # a semântica correta. Os países desta execução sobrescrevem suas próprias
    # entradas (dado mais recente vence); os demais são preservados.
    consolidado: Dict[str, Any] = {}
    if output_path.exists():
        try:
            anterior = json.loads(output_path.read_text(encoding="utf-8"))
            if isinstance(anterior, dict):
                consolidado.update(anterior)
        # ValueError cobre JSONDecodeError E UnicodeDecodeError (arquivo com
        # byte inválido em UTF-8 estoura no read_text, não no json.loads).
        except (ValueError, OSError) as exc:
            logger.warning(
                "[PRADO] Relatório existente ilegível (%s) — será recriado. %s",
                output_path, exc,
            )
    novos = len([a for a in (resultados or {}) if a not in consolidado])
    consolidado.update(resultados or {})

    output_path.write_text(
        json.dumps(consolidado, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    logger.info(
        "[PRADO] Relatório salvo em: %s (%d país(es) no total, %d novo(s)).",
        output_path, len(consolidado), novos,
    )
    return output_path
