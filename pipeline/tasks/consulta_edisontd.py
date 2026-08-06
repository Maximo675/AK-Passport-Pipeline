"""
Consulta de documentos de viagem no EdisonTD
(Polícia Nacional Holandesa — https://www.edisontd.nl)

Usado como fonte secundária para países NÃO cobertos pelo PRADO
(i.e., países fora da UE / parceiros bilaterais europeus).

Fluxo:
  1. Verifica cache local (JSON). Se país já consultado, retorna do cache.
  2. Usa Playwright para navegar até /country-browser/. O site não exige
     login de verdade — só um aviso/termo de uso com um botão "OK" (ou
     "Accept"/"Agree") pra dispensar antes de liberar o acesso completo.
     `_aceitar_disclaimer` cuida disso. Um formulário de usuário/senha real
     só é tentado (via `_do_login`) no caso raro de a página realmente
     exigir credenciais — hoje isso não acontece na prática.
  3. Encontra o ID numérico do país e navega para
     /document-type-browser/{country_id} pra extrair os documentos.
  4. Salva resultado no cache para execuções futuras.

Pré-requisitos:
  pip install playwright pycountry
  playwright install chromium

  AKP_EDISON_USER / AKP_EDISON_PASS são OPCIONAIS — só usadas no fallback
  raro de login real (ver acima). Não são necessárias pro fluxo normal.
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

from pipeline.config import (
    EDISON_ATRASO_DETALHE_S,
    EDISON_BAIXAR_IMAGENS,
    EDISON_BUSCAR_ANO_DETALHE,
    EDISON_CAPTURAR_EVIDENCIA,
    EDISON_COUNTRY_URL,
    EDISON_DOC_URL,
    EDISON_MAX_IMAGENS_REFERENCIA,
    EDISON_MAX_MODELOS_DETALHE,
    EDISON_MODELOS_COM_EVIDENCIA,
    EDISON_PASS,
    EDISON_USER,
    EVIDENCIAS_DIR,
    PATH_EDISON_CACHE,
)

_log = logging.getLogger(__name__)

EDISON_BASE  = "https://www.edisontd.nl"
EDISON_LOGIN = f"{EDISON_BASE}/account/login/"

# Termos que identificam um passaporte no `tipo_desc` do EdisonTD.
#
# Usado em DOIS lugares que precisam concordar: o filtro que decide de quais
# modelos vale a pena abrir a página de detalhe (Passo 6 de `_scrape_edison`) e
# o filtro `apenas_passaportes` de `enriquecer_paises_edisontd`. Estavam
# duplicados como literais; se divergirem, o scraper volta a pagar página de
# detalhe + print + downloads por documento que será descartado depois.
_TERMOS_PASSAPORTE = ("passport", "pasaporte", "passaporte")

# Tipos que CONTÊM a palavra "passport" mas NÃO são passaporte.
#
# BUG ENCONTRADO EM PRODUÇÃO (2026-08-04): o EdisonTD tem o tipo
# "Seaman's Book/Passport/Certificate" — caderneta de marítimo. O filtro
# `"passport" in desc` aceitava isso como passaporte, então cadernetas entravam
# na contagem de passaportes do país e podiam ser escolhidas como modelo de
# referência do card. Foi visto nos dados da Bélgica:
#     001 - Seaman's book has green cover → Seaman's Book/Passport/Certificate
_TERMOS_NAO_PASSAPORTE = ("seaman", "seafarer", "marítimo", "maritimo")

# O passaporte comum é a referência certa para o card: os documentos que vêm do
# bucket são documentos de viagem de cidadão, não diplomáticos nem de serviço.
_RE_PASSAPORTE_NACIONAL = re.compile(r"national\s+passport", re.IGNORECASE)


def _e_passaporte_desc(desc: Optional[str]) -> bool:
    """True se a descrição de tipo do EdisonTD é de passaporte de verdade."""
    d = (desc or "").lower()
    if any(t in d for t in _TERMOS_NAO_PASSAPORTE):
        return False
    return any(t in d for t in _TERMOS_PASSAPORTE)


def _chave_recencia(doc: dict) -> tuple:
    """
    Ordena modelos do mais recente para o mais antigo (usar com reverse=True).

    TRÊS CRITÉRIOS FORAM TENTADOS E DOIS FORAM REFUTADOS POR DADOS REAIS
    -------------------------------------------------------------------
    Passaportes NACIONAIS da Bulgária, coletados ao vivo em 2026-08-04
    (/country-browser/ → Bulgaria → /document-details/*):

        seq  id     modelo                                              ano
        010  6414   e-Passport, maroon cover, defracting foil laminate  —
        011  10322  Second portrait on page 3                          —
        104  2894   Model 1973. Passport contains 48 pages             1973
        107  4658   Two photographs on the biopage                      —

    1. POR ANO — refutado. Só os modelos antigos publicam ano, então `max(ano)`
       elegia o "Model 1973" como o mais recente da Bulgária. O card afirmava
       1973 com confiança e anexava as imagens de reação UV desse modelo
       obsoleto como referência oficial.

    2. POR SEQUÊNCIA — refutado. A numeração NÃO é cronológica: o `104` é
       literalmente "Model 1973", logo a família `1xx` é antiga, enquanto `011`
       ("segundo retrato na página 3", recurso moderno) é o atual. Numericamente
       `107 > 11`, ou seja, o inverso da realidade. Também não dá para dizer que
       "0xx é moderno e 1xx é legado" em geral: na Bélgica os ÚNICOS passaportes
       nacionais são `111` e `114`, e a Bélgica obviamente não usa passaporte dos
       anos 70.

    3. POR ID DO REGISTRO — o que sobrou, e o único que bate com os dados. A
       ordem dos IDs (2894 → 4658 → 6414 → 10322) reproduz exatamente a ordem
       cronológica real dos quatro modelos búlgaros. Confere com outros países:
       Angola `/document-details/10269` é "Model 2025"; Luxemburgo é 10323.

    LIMITAÇÃO CONHECIDA, e é honesta declarar: o ID reflete quando o registro
    foi CADASTRADO na base, não quando o passaporte foi emitido. Se o EdisonTD
    catalogar hoje um modelo antigo, ele recebe ID alto e seria eleito como o
    mais recente. É o melhor sinal disponível, não um sinal perfeito — e é por
    isso que o card mostra a descrição do modelo e trata o ano como REFERÊNCIA a
    confirmar, em vez de afirmar autenticidade.

    A sequência e o ano continuam sendo coletados e exibidos no card; só não
    servem para ordenar.
    """
    return (
        bool(_RE_PASSAPORTE_NACIONAL.search(doc.get("tipo_desc") or "")),
        doc.get("model_id") or 0,
    )


# ─── MAPEAMENTO alpha3 → nome em inglês (fallback sem pycountry) ─────────────

# Nomes que o EdisonTD usa e que NÃO batem com o pycountry.
#
# Levantado com dados, não com palpite: `scripts/diagnosticar_paises_edisontd.py`
# testou os 62 países de PAISES_PRADO contra as 229 <option> do site em
# 2026-08-04 e apontou exatamente 3 divergências. Rode-o de novo se um país
# voltar com 0 documentos sem motivo aparente.
#
# O sintoma é traiçoeiro: sem casar o nome, o país volta com lista VAZIA e sem
# nenhum erro. Antes das correções deste dia, isso era gravado no cache como
# "país sem catálogo" e o país nunca mais era consultado.
#
# CUIDADO com CZE: o site tem TAMBÉM "Czechoslovakia (Former)". O casamento
# parcial de `_find_country_doc_url` pegaria o país errado se o apelido fosse só
# "Czech" — por isso o valor é o nome completo, que resolve no casamento exato.
_ALIAS_NOME_EDISON: Dict[str, str] = {
    "BIH": "Bosnia-Herzegovina",   # pycountry: "Bosnia and Herzegovina"
    "CZE": "Czech Republic",       # pycountry: "Czechia" (nome oficial atual)
    "RKS": "Kosovo",               # Kosovo não tem código ISO; pycountry não resolve
    # ── Encontrados na varredura dos 249 países (2026-08-05) ──────────────────
    # O CPV é o que motivou a varredura: caiu em produção, card criado sem
    # nenhuma evidência, e não estava em PAISES_PRADO — então a rodada anterior
    # do diagnóstico, limitada àqueles 62, nunca o testou.
    "CPV": "Cape Verde",           # pycountry: "Cabo Verde" (nome oficial atual)
    "VNM": "Vietnam",              # pycountry: "Viet Nam"
    "TLS": "Timor Leste",          # pycountry: "Timor-Leste" (com hífen)
    "VEN": "Venezuela (Republica Bolivariana de)",
    # Os dois abaixo são ERRO DE DIGITAÇÃO do próprio site, não variação de
    # nomenclatura. Mantidos exatamente como ele escreve, porque é com o texto
    # dele que o casamento acontece.
    "SAU": "Saudia Arabia",        # o site escreve "Saudia", não "Saudi"
    "SLB": "Solomons Islands",     # o site escreve "Solomons", não "Solomon"
    "KAZ": "Kazakstan",            # o site escreve "Kazakstan", sem o "h"
    # Nomes antigos, que o site manteve.
    "CIV": "Ivory Coast",          # pycountry: "Côte d'Ivoire"
    "SWZ": "Swaziland",            # pycountry: "Eswatini" (nome desde 2018)
    # ── COLISÕES DE SUBSTRING — o caso mais perigoso deste mapa ───────────────
    #
    # O casamento parcial de `_find_country_doc_url` compara nos dois sentidos
    # (`nome in opção` OU `opção in nome`). Isso faz um país casar com OUTRO
    # quando o nome de um é pedaço do nome do outro. Não é hipótese: apareceu nos
    # dados. Nos logs da migração, KOR e PRK saíram com números IDÊNTICOS —
    # 30 documentos, 19 passaportes, mesmo `id 10227` — porque "Korea" é
    # substring de "Korea, Democratic People's Republic of". A Coreia do Norte
    # estava recebendo a referência da Coreia do Sul.
    #
    # Num card que vai para a Polícia Federal, isso é a imagem de reação UV do
    # país errado apresentada como referência oficial.
    "PRK": "North Korea",          # pycountry: "Korea, Democratic People's Republic of"
    "KOR": "Korea",                # explícito para não depender da ordem das <option>
    "COD": "Congo, Democratic Republic",  # não confundir com "Congo" (COG)
    "COG": "Congo",
    "ASM": "Samoa (American)",
    "WSM": "Samoa (Former West-Samoa)",   # Samoa independente era "Western Samoa"
    # "China" é substring de três opções — o país, Hong Kong e Macao. Sem este
    # apelido a China não resolve NADA (a etapa parcial recusa ambiguidade), e
    # ela é país de volume alto no bucket. HKG e MAC não precisam de apelido:
    # "Hong Kong" e "Macao" aparecem em uma opção cada.
    "CHN": "China (People's Republic of)",
}

# BES ("Bonaire, Sint Eustatius and Saba") fica DELIBERADAMENTE fora do mapa: o
# EdisonTD trata "Bonaire" e "Saba" como países separados, então não existe uma
# resposta única e correta para o código ISO combinado. Melhor falhar e aparecer
# no log do que escolher metade do território em silêncio.


def _alpha3_to_name(alpha3: str) -> Optional[str]:
    """Tenta converter alpha3 ISO 3166-1 para nome em inglês do país."""
    # Alias primeiro: é uma correção deliberada sobre o pycountry, então precisa
    # ter precedência sobre ele — não ser um fallback para quando ele falha.
    alias = _ALIAS_NOME_EDISON.get(alpha3.upper())
    if alias:
        return alias
    try:
        import pycountry
        country = pycountry.countries.get(alpha_3=alpha3)
        return country.name if country else None
    except ImportError:
        return None


# ─── CACHE LOCAL ──────────────────────────────────────────────────────────────

def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.is_file():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            _log.warning("[EDISON] Cache corrompido, ignorado: %s", exc)
    return {}


def _save_cache(cache_path: Path, data: Dict[str, Any]) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


# ─── PLAYWRIGHT ───────────────────────────────────────────────────────────────

def _playwright_disponivel() -> bool:
    try:
        import playwright  # noqa: F401
        return True
    except ImportError:
        return False


def _find_country_doc_url(page, alpha3: str) -> Optional[str]:
    """
    Lê o <select> de países do country-browser e retorna a URL de
    document-type-browser correspondente ao país alpha3.

    Confirmado navegando o site de verdade (2026-07): o EdisonTD lista os
    países num único <select> (não em links soltos) — cada <option> tem o
    nome do país em inglês como texto visível e o caminho relativo (ex:
    "/document-type-browser/403" para o Brasil) como atributo `value`.

    Casamento por nome via pycountry (alpha3 → nome em inglês), com
    fallback pra correspondência parcial — nomes oficiais às vezes
    divergem entre pycountry e o EdisonTD (ex: "Congo, Democratic
    Republic" no site vs. nome ISO mais formal do pycountry).
    """
    options = page.query_selector_all("select option")

    candidatos: List[tuple] = []
    for opt in options:
        valor = (opt.get_attribute("value") or "").strip()
        texto = (opt.inner_text() or "").strip()
        # SÓ opções que apontam para país. A página tem DOIS <select> — o de
        # países e o de IDIOMAS ("fr - French", "nl - Dutch", ...) — e
        # `select option` varre os dois.
        #
        # Sem este filtro, o casamento parcial da etapa 2 pode eleger uma opção
        # de idioma: "French Southern Territories" e "French Guiana" casam com
        # "fr - French". O `value` do idioma não é uma URL de
        # document-type-browser, então o resultado seria uma navegação para lugar
        # nenhum — e o país sairia sem evidência, sem erro nenhum no log.
        # (Descoberto em 2026-08-05, ao varrer os 249 países.)
        if "/document-type-browser/" not in valor:
            continue
        if valor and texto and texto.lower() not in ("--select--", "select"):
            candidatos.append((texto, valor))

    if not candidatos:
        _log.debug("[EDISON] %s — nenhuma opção de país encontrada no <select>.", alpha3)
        return None

    name = _alpha3_to_name(alpha3)
    if name:
        name_up = name.upper()

        # 1) match exato
        for texto, valor in candidatos:
            if texto.upper() == name_up:
                full = f"{EDISON_BASE}{valor}" if valor.startswith("/") else valor
                _log.debug("[EDISON] %s — país encontrado (match exato '%s'): %s", alpha3, texto, full)
                return full

        # 2) match parcial — só se for INEQUÍVOCO.
        #
        # Antes esta etapa retornava no PRIMEIRO parcial que encontrasse, e isso
        # elegia o país errado quando o nome de um é pedaço do nome de outro.
        # Aconteceu de verdade: "Korea" é substring de "Korea, Democratic
        # People's Republic of", então a Coreia do Norte recebia a página da
        # Coreia do Sul — os dois países saíram com dados idênticos na migração.
        #
        # Agora, com mais de um candidato, a função FALHA em vez de escolher.
        # Falhar é melhor: o país volta sem documentos, não é cacheado (ver
        # `consultar_pais_edisontd`) e o log diz exatamente quais eram os
        # candidatos, para virar um apelido em `_ALIAS_NOME_EDISON`. Escolher
        # errado em silêncio coloca a referência de outro país no card.
        parciais = [
            (texto, valor)
            for texto, valor in candidatos
            if name_up in texto.upper() or texto.upper() in name_up
        ]
        if len(parciais) == 1:
            texto, valor = parciais[0]
            full = f"{EDISON_BASE}{valor}" if valor.startswith("/") else valor
            _log.debug(
                "[EDISON] %s — país encontrado (match parcial '%s'): %s",
                alpha3, texto, full,
            )
            return full
        if len(parciais) > 1:
            _log.warning(
                "[EDISON] %s — nome '%s' casa parcialmente com %d países: %s. "
                "AMBÍGUO, então nada foi escolhido. Adicione o país correto em "
                "_ALIAS_NOME_EDISON (consulta_edisontd.py).",
                alpha3, name, len(parciais), [t for t, _ in parciais],
            )
            return None

    _log.debug(
        "[EDISON] %s — não encontrado no <select> (nome tentado: '%s'). Exemplos: %s",
        alpha3, name, [c[0] for c in candidatos[:5]],
    )
    return None


_RE_ANO = re.compile(r"\b(19|20)\d{2}\b")

# Sequência do modelo dentro do país: o campo "Model" do EdisonTD tem o formato
# "NNN - descrição" (ex.: "011 - Second portrait on page 3").
#
# POR QUE ISTO IMPORTA MAIS QUE O ANO (descoberto 2026-07-31, investigando a
# Bulgária): a numeração é por PAÍS, monotônica, e está SEMPRE presente. O ano,
# não — só alguns modelos o publicam. Amostra real da Bulgária:
#
#     011 - Second portrait on page 3   ← o mais novo, SEM ano
#     007 - Model 2022                  ← tem ano
#     004 - Biopage on page 2           ← sem ano
#     001 - Passport has dark red cover ← o mais antigo, sem ano
#
# Escolher o modelo de referência por `max(ano)` fazia o card afirmar que o
# passaporte búlgaro mais recente era de **1973** — um modelo antigo cuja
# descrição continha um ano, enquanto os recentes não têm nenhum. Além do ano
# errado, as imagens de referência baixadas eram desse modelo obsoleto: o card
# mostraria a reação UV de um passaporte de 1973 como referência da Bulgária.
#
# A sequência também concorda com o ID de registro do site (o modelo 011 da
# Bulgária é o /document-details/10322, o ID mais alto do país), o que dá dois
# sinais independentes apontando para o mesmo modelo.
_RE_MODELO_SEQ = re.compile(r"^\s*(\d+)\s*-")

# ─── IMAGENS DE REFERÊNCIA (reação UV e marcas de segurança) ─────────────────
#
# Rótulos CONFIRMADOS AO VIVO (2026-07-31), amostrando 8 páginas de detalhe
# (/document-details/{6000,8500,9000,9500,10000,10200,10250,10269}). A variedade
# real é maior do que parece à primeira vista, e cada surpresa abaixo quebraria
# uma implementação ingênua:
#
#   UV       "UV reaction identity page/card (front)", "UV reaction front",
#            "UV reaction back", "UV reaction", "Uv reactions"
#            → o "v" minúsculo em "Uv reactions" exige case-insensitive; o "s"
#              final exige o plural opcional no padrão.
#
#   MARCAS   "Security feature (1)", "Security feature (2)",
#            "Security feature (3)", "Security feature (6)",
#            "Security feature (8)", "Security feature front (1)",
#            "Security feature back (3)"
#            → a numeração NÃO é sequencial e NÃO começa em 1. Procurar por
#              "Security feature 1"/"2" fixos retorna VAZIO EM SILÊNCIO na
#              maioria dos modelos. Por isso capturamos todos os capítulos que
#              casam com o padrão, em vez de slots fixos.
#
# Também confirmado: páginas válidas (HTTP 200) com ZERO imagens existem
# (ex.: 10268), e algumas retornam 403. Ambos os casos precisam degradar
# silenciosamente — um modelo sem imagem não pode derrubar o país inteiro.
_RE_ROTULO_UV = re.compile(r"uv\s*reactions?", re.IGNORECASE)
_RE_ROTULO_MARCA = re.compile(r"security\s+features?", re.IGNORECASE)

# JS que percorre o DOM da página de detalhe e devolve (rótulo, src) de cada
# miniatura de capítulo. Mesma técnica do Passo 5 (busca por estrutura, subindo
# do <img> até achar o texto do capítulo) em vez de classes CSS — o site já
# quebrou `_find_country_doc_url` uma vez por mudança de classe.
#
# Apesar do alt="chapter thumbnail", o src aponta para o ativo em resolução
# cheia: a imagem UV do modelo 10269 mede 2100x1467. Serve para comparação
# visual, não é miniatura decorativa.
_JS_IMAGENS_CAPITULOS = """
() => {
  const imgs = Array.from(document.querySelectorAll('img[alt="chapter thumbnail"]'));
  return imgs.map(img => {
    let el = img, rotulo = null;
    for (let k = 0; k < 5 && el; k++) {
      el = el.parentElement;
      if (!el) break;
      const t = el.textContent ? el.textContent.trim().split('\\n')[0].trim() : '';
      if (t && t.length < 70) { rotulo = t; break; }
    }
    return { rotulo: rotulo, src: img.getAttribute('src') };
  }).filter(x => x.src);
}
"""


def _slug_rotulo(rotulo: str) -> str:
    """
    Transforma o rótulo do capítulo em pedaço de nome de arquivo seguro.

    "UV reaction identity page/card (front)" → "uv_reaction_identity_page_card_front"

    A barra em "page/card" é o motivo pelo qual isso não é opcional: usada crua,
    viraria separador de diretório e a gravação falharia.
    """
    slug = re.sub(r"[^a-z0-9]+", "_", rotulo.lower()).strip("_")
    return slug[:60] or "capitulo"


def _baixar_imagens_referencia(
    page, url_detalhe: str, alpha3: str, model_id: str
) -> Dict[str, str]:
    """
    Baixa as imagens de referência (reação UV + marcas de segurança) do modelo.

    O download reusa `page.context.request`, e não um cliente HTTP novo, porque
    a sessão do Playwright já carrega os cookies do disclaimer aceito. Um
    httpx.get() cru nesses /media/... tende a voltar 403.

    A reação UV vem PRIMEIRO na ordenação, antes das marcas de segurança: ela é
    a evidência central (foi o que revelou a falsificação), então nunca pode ser
    a descartada quando o teto de imagens corta a lista.

    Returns:
        {rotulo_legivel: caminho_no_disco}. Dicionário VAZIO se a página não tem
        imagens, se o download falhou ou se o toggle está desligado. Nunca
        levanta exceção.
    """
    try:
        capitulos = page.evaluate(_JS_IMAGENS_CAPITULOS)
    except Exception as exc:
        _log.debug("[EDISON] %s — falha ao ler capítulos de %s: %s", alpha3, url_detalhe, exc)
        return {}

    if not capitulos:
        _log.debug("[EDISON] %s — nenhuma miniatura de capítulo em %s.", alpha3, url_detalhe)
        return {}

    # O JS devolve a miniatura mesmo sem rótulo reconhecido (subiu 5 níveis sem
    # achar texto curto) justamente para que ela seja CONTADA aqui. Filtrar no
    # JS deixaria esta salvaguarda inalcançável: se o layout mudar e os rótulos
    # pararem de ser encontrados, o scraper continuaria "funcionando" e
    # devolvendo zero imagens, sem nenhum sinal. Entradas sem rótulo não casam
    # nenhuma das regexes abaixo, então não passam da contagem.
    sem_rotulo = sum(1 for c in capitulos if not c.get("rotulo"))
    if sem_rotulo:
        _log.warning(
            "[EDISON] %s — %d de %d miniatura(s) sem rótulo reconhecível em %s. "
            "O heurístico de rótulo pode ter regredido (layout novo?).",
            alpha3, sem_rotulo, len(capitulos), url_detalhe,
        )

    # UV primeiro, marcas depois; preserva a ordem original dentro de cada grupo.
    uv = [c for c in capitulos if _RE_ROTULO_UV.search(c["rotulo"] or "")]
    marcas = [c for c in capitulos if _RE_ROTULO_MARCA.search(c["rotulo"] or "")]
    selecionados = (uv + marcas)[:EDISON_MAX_IMAGENS_REFERENCIA]

    if not selecionados:
        _log.debug(
            "[EDISON] %s — %d capítulos em %s, nenhum de UV/marca. Rótulos: %s",
            alpha3, len(capitulos), url_detalhe,
            [c["rotulo"] for c in capitulos][:12],
        )
        return {}

    baixadas: Dict[str, str] = {}
    for cap in selecionados:
        src = cap["src"]
        url_img = src if src.startswith("http") else f"{EDISON_BASE}{src}"
        try:
            resp = page.context.request.get(url_img, timeout=20_000)
            if not resp.ok:
                _log.debug(
                    "[EDISON] %s — HTTP %s ao baixar %r (%s).",
                    alpha3, resp.status, cap["rotulo"], url_img,
                )
                continue
            dados = resp.body()
        except Exception as exc:
            _log.debug("[EDISON] %s — erro ao baixar %r: %s", alpha3, cap["rotulo"], exc)
            continue

        if not dados:
            continue

        sufixo = Path(src.split("?")[0]).suffix.lower() or ".jpg"
        if sufixo not in (".jpg", ".jpeg", ".png", ".webp", ".gif"):
            sufixo = ".jpg"

        # Colisões são possíveis por dois caminhos, e a desambiguação precisa
        # cobrir OS DOIS:
        #   1. rótulos idênticos (dois "UV reaction" no mesmo modelo);
        #   2. rótulos DIFERENTES que colapsam no mesmo slug — "UV reaction
        #      (front)" e "UV reaction front" viram ambos "uv_reaction_front",
        #      e `_slug_rotulo` ainda trunca em 60 chars.
        # Por isso o teste de unicidade é sobre o NOME DO ARQUIVO, não sobre o
        # rótulo: desambiguar só a chave do dict deixaria o segundo arquivo
        # sobrescrevendo o primeiro, com duas chaves apontando pro mesmo
        # caminho — o card anexaria a mesma imagem duas vezes, sem sinal de erro.
        rotulo = cap["rotulo"]
        slug_base = _slug_rotulo(rotulo)
        slug = slug_base
        chave = rotulo
        n = 2
        caminhos_usados = set(baixadas.values())
        while True:
            destino = EVIDENCIAS_DIR / f"{alpha3}_edisontd_{model_id}_{slug}{sufixo}"
            if str(destino) not in caminhos_usados and chave not in baixadas:
                break
            slug = f"{slug_base}_{n}"
            chave = f"{rotulo} [{n}]"
            n += 1
        try:
            EVIDENCIAS_DIR.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(dados)
            baixadas[chave] = str(destino)
        except Exception as exc:
            _log.debug("[EDISON] %s — falha ao gravar %s: %s", alpha3, destino, exc)

    if baixadas:
        _log.info(
            "[EDISON] %s — %d imagem(ns) de referência do modelo %s: %s",
            alpha3, len(baixadas), model_id, list(baixadas.keys()),
        )
    return baixadas


def _extrair_detalhe_modelo(
    page, url_detalhe: str, alpha3: str, baixar_evidencia: bool = True
) -> Optional[Dict[str, Any]]:
    """
    Abre a página de detalhe de um modelo e extrai o campo "Model:" e o ano.

    Estrutura confirmada ao vivo (2026-07-30) em
    https://www.edisontd.nl/document-details/10269 (Angola):

        Country:        Angola
        Document type:  National Passport
        Model:          003 - Model 2025      ← ano vem daqui

    Os rótulos aparecem como texto na barra lateral. Em vez de depender de
    classes CSS (que mudam sem aviso — foi o que quebrou
    `_find_country_doc_url` antes), procuramos pelo RÓTULO e pegamos o texto
    que vem depois dele. Mais estável a mudanças de layout.

    Returns:
        {"modelo": "003 - Model 2025", "ano": 2025} — ou None se não deu para
        extrair. Nunca levanta exceção: uma página de detalhe indisponível não
        deve derrubar a consulta do país inteiro.
    """
    from playwright.sync_api import TimeoutError as PWTimeout

    try:
        page.goto(url_detalhe, wait_until="domcontentloaded", timeout=20_000)
    except PWTimeout:
        _log.debug("[EDISON] %s — timeout na página de detalhe %s.", alpha3, url_detalhe)
        return None
    except Exception as exc:
        _log.debug("[EDISON] %s — erro ao abrir %s: %s", alpha3, url_detalhe, exc)
        return None

    try:
        texto = page.inner_text("body")
    except Exception:
        return None

    # Pega a linha seguinte ao rótulo "Model:" (o valor fica no elemento
    # abaixo, então no innerText aparece na linha de baixo).
    modelo = None
    linhas = [l.strip() for l in texto.splitlines()]
    for i, linha in enumerate(linhas):
        if linha.rstrip(":").strip().lower() == "model":
            # Próxima linha não vazia
            for prox in linhas[i + 1:i + 4]:
                if prox:
                    modelo = prox
                    break
            break

    if not modelo:
        _log.debug("[EDISON] %s — campo 'Model' não encontrado em %s.", alpha3, url_detalhe)
        return None

    m = _RE_ANO.search(modelo)
    ano = int(m.group()) if m else None
    if ano is None:
        _log.debug(
            "[EDISON] %s — 'Model' sem ano reconhecível (%r) em %s.",
            alpha3, modelo, url_detalhe,
        )

    # ── Print da página como evidência ────────────────────────────────────
    # Requisito trazido pela Polícia Federal (2026-07-30): o card precisa
    # comprovar que a informação é real e verificável, não afirmação da
    # automação. A captura fica no disco e é anexada ao card junto com a URL
    # da fonte — assim quem audita vê o que a automação viu, no momento em
    # que viu, sem depender do site continuar igual (ou acessível).
    caminho_print = None
    model_id = url_detalhe.rstrip("/").split("/")[-1]
    if EDISON_CAPTURAR_EVIDENCIA and baixar_evidencia:
        try:
            EVIDENCIAS_DIR.mkdir(parents=True, exist_ok=True)
            destino = EVIDENCIAS_DIR / f"{alpha3}_edisontd_{model_id}.png"
            page.screenshot(path=str(destino), full_page=True)
            caminho_print = str(destino)
        except Exception as exc:
            _log.debug("[EDISON] %s — falha ao capturar print: %s", alpha3, exc)

    # ── Imagens de referência (reação UV + marcas de segurança) ───────────────
    # O print acima prova o que o SITE diz. Estas imagens são o que permite
    # comparar com o DOCUMENTO analisado — ver comentário de
    # EDISON_BAIXAR_IMAGENS em config.py.
    imagens_referencia: Dict[str, str] = {}
    if EDISON_BAIXAR_IMAGENS and baixar_evidencia:
        imagens_referencia = _baixar_imagens_referencia(
            page, url_detalhe, alpha3, model_id
        )

    # Sequência do modelo no país ("011 - ..." → 11). É o critério de recência
    # confiável; ver o comentário longo em `_RE_MODELO_SEQ`.
    m_seq = _RE_MODELO_SEQ.match(modelo)
    seq = int(m_seq.group(1)) if m_seq else None
    if seq is None:
        _log.debug(
            "[EDISON] %s — 'Model' fora do padrão 'NNN - ...' (%r) em %s; "
            "recência deste modelo terá de cair no ano.",
            alpha3, modelo, url_detalhe,
        )

    return {
        "modelo": modelo,
        "ano": ano,
        "seq": seq,
        "url_fonte": url_detalhe,
        "print": caminho_print,
        "imagens_referencia": imagens_referencia,
        "capturado_em": datetime.now(timezone.utc).isoformat(),
    }


def _aceitar_disclaimer(page, alpha3: str) -> bool:
    """
    O EdisonTD não exige login de verdade pra navegação básica — só mostra
    um aviso/termo de uso (disclaimer) com um botão de confirmação antes de
    liberar o acesso completo. Essa função procura e clica nesse botão.

    Tenta múltiplos textos (PT/EN/NL, já que o site é da polícia holandesa)
    e, se não encontrar nada clicável, assume que não havia disclaimer pra
    dispensar (não é necessariamente um erro — algumas sessões/cookies já
    vêm com o termo aceito).

    Retorna True se clicou em algo ou se não havia nada a dispensar.
    """
    textos_botao = [
        "OK", "Ok", "Accept", "I agree", "I Agree", "Agree",
        "Akkoord", "Doorgaan", "Continue", "Confirm",
    ]
    def _esperar_apos_clique() -> None:
        """
        Espera o carregamento DEPOIS do clique, em bloco próprio.

        Antes o `wait_for_load_state` ficava dentro do mesmo `try` do clique, com
        `except Exception: continue`. Consequência: quando o clique FUNCIONAVA mas
        a espera estourava — e ela estourava, porque era `networkidle` e o site
        tem cookies analíticos —, o sucesso era descartado e o laço seguia
        tentando os outros rótulos numa página que já havia navegado. Aqui a
        falha da espera é inofensiva: o clique já aconteceu.
        """
        try:
            page.wait_for_load_state("domcontentloaded", timeout=10_000)
        except Exception:
            pass

    for texto in textos_botao:
        try:
            botao = page.get_by_role("button", name=texto, exact=False)
            if botao.count() > 0:
                botao.first.click(timeout=3_000)
                _esperar_apos_clique()
                _log.debug("[EDISON] %s — disclaimer dispensado (botão '%s').", alpha3, texto)
                return True
        except Exception:
            pass
        try:
            link = page.get_by_role("link", name=texto, exact=False)
            if link.count() > 0:
                link.first.click(timeout=3_000)
                _esperar_apos_clique()
                _log.debug("[EDISON] %s — disclaimer dispensado (link '%s').", alpha3, texto)
                return True
        except Exception:
            continue

    # Nada encontrado pra clicar — provavelmente não havia disclaimer nessa
    # navegação (ex: cookie de sessão anterior já aceitou).
    return True


def _do_login(page, alpha3: str) -> bool:
    """Preenche o formulário de login. Retorna True se bem-sucedido."""
    if not (EDISON_USER and EDISON_PASS):
        _log.warning(
            "[EDISON] %s — site pediu login mas credenciais não configuradas. "
            "Defina AKP_EDISON_USER e AKP_EDISON_PASS.",
            alpha3,
        )
        return False

    _log.info("[EDISON] %s — login necessário, autenticando...", alpha3)
    try:
        from playwright.sync_api import TimeoutError as PWTimeout
        page.fill("input[name='username']", EDISON_USER)
        page.fill("input[name='password']", EDISON_PASS)
        page.click("button[type='submit'], input[type='submit']")
        page.wait_for_load_state("networkidle", timeout=20_000)
    except Exception as exc:
        _log.warning("[EDISON] Falha ao autenticar para '%s': %s", alpha3, exc)
        return False

    if "login" in page.url.lower():
        _log.warning(
            "[EDISON] %s — login falhou. Verifique AKP_EDISON_USER e AKP_EDISON_PASS.",
            alpha3,
        )
        return False
    return True


def _scrape_edison(alpha3: str, page=None) -> Optional[List[Dict[str, Any]]]:
    """
    Acessa o EdisonTD e busca documentos de viagem do país informado.

    Fluxo:
      1. Navega para /country-browser/ — dispensa o disclaimer/termo de uso
         (sem login real; só cai no fallback de usuário/senha se sobrar um
         campo de senha na página).
      2. Lê o <select> de países e acha a URL de document-type-browser do
         país (pelo nome em inglês via pycountry).
      3. Navega direto pra essa URL e extrai os modelos (links
         /model-browser/{id}, agrupados por heading — tipo de documento).

    Args:
        alpha3: Sigla Alpha-3 do país.
        page:   Página do Playwright já aberta, opcional. Quando fornecida
                (chamada em lote — ver `enriquecer_paises_edisontd`),
                reaproveita o mesmo navegador/contexto entre vários países,
                em vez de abrir um novo (e refazer o disclaimer) a cada
                chamada. None = abre e fecha navegador próprio, como antes.

    Retorna:
        Lista de dicts com os documentos, [] se país não encontrado,
        None se Playwright indisponível ou site inacessível.
    """
    if not _playwright_disponivel():
        _log.warning(
            "[EDISON] Playwright não instalado. Execute:\n"
            "  pip install playwright\n"
            "  playwright install chromium"
        )
        return None

    from playwright.sync_api import TimeoutError as PWTimeout, sync_playwright

    documentos: List[Dict[str, Any]] = []
    _dono_do_navegador = page is None
    _pw = None
    _browser = None

    try:
        if _dono_do_navegador:
            _pw = sync_playwright().start()
            _browser = _pw.chromium.launch(headless=True)
            ctx = _browser.new_context(
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                ),
                locale="en-US",
            )
            page = ctx.new_page()

        # ── Passo 1: Navega para country-browser ─────────────────────────
        #
        # `wait_until="domcontentloaded"` e NÃO "networkidle" (2026-08-04).
        #
        # O `networkidle` espera 500 ms sem NENHUM tráfego de rede. O EdisonTD
        # carrega cookies analíticos (o próprio disclaimer os menciona), então um
        # beacon atrasado mantém a conexão "ativa" e o timeout de 20 s estoura com
        # a página já perfeitamente utilizável. Foi o que derrubou 4 de 11 países
        # numa execução e 2 de 5 na seguinte, sempre com "Timeout ao acessar
        # country-browser" — e de forma intermitente, o que é a assinatura desse
        # problema, não de site fora do ar.
        #
        # Duas tentativas porque a falha é intermitente e o custo de repetir uma
        # navegação é irrisório perto de perder o país inteiro do lote.
        erro_nav = None
        for tentativa in (1, 2):
            try:
                page.goto(
                    EDISON_COUNTRY_URL, wait_until="domcontentloaded", timeout=30_000
                )
                erro_nav = None
                break
            except PWTimeout as exc:
                erro_nav = exc
                _log.warning(
                    "[EDISON] %s — timeout no country-browser (tentativa %d/2).",
                    alpha3, tentativa,
                )
                time.sleep(3)
        if erro_nav is not None:
            _log.warning("[EDISON] Timeout ao acessar country-browser.")
            return None

        # ── Passo 2: dispensa disclaimer/termo de uso, se aparecer ─────────
        # O site normalmente NÃO exige login de verdade — só um aviso com
        # botão de confirmação (ver _aceitar_disclaimer). Só tentamos o
        # fluxo de usuário/senha (_do_login) no caso raro de sobrar um
        # campo de senha na página mesmo depois de dispensar o aviso.
        _aceitar_disclaimer(page, alpha3)

        if page.query_selector("input[type='password']"):
            if not _do_login(page, alpha3):
                return None
            # Volta para country-browser após login
            try:
                page.goto(
                    EDISON_COUNTRY_URL, wait_until="domcontentloaded", timeout=30_000
                )
            except PWTimeout:
                _log.warning("[EDISON] Timeout ao acessar country-browser após login.")
                return None

        # ── Passo 3: Encontra o link do país ─────────────────────────────
        #
        # ACEITAR O DISCLAIMER TIRA A PÁGINA DO country-browser (2026-08-04).
        #
        # Confirmado navegando à mão: clicar no "OK" do aviso leva para
        # /about — NÃO recarrega o country-browser. Como o Passo 2 acabou de
        # aceitar o disclaimer, o `<select>` de países pode simplesmente não
        # existir na página atual, e `_find_country_doc_url` então loga "país não
        # encontrado" e devolve lista vazia. O país sai com 0 documentos e o card
        # sem evidência nenhuma — sem erro em log, parecendo "país sem catálogo".
        #
        # Era o que acontecia com BIH e CZE (e explica a intermitência: depende
        # de o disclaimer aparecer ou não naquela sessão). A correção é garantir
        # que estamos de volta no country-browser antes de ler o <select>.
        def _garantir_select() -> bool:
            # `state="attached"` é OBRIGATÓRIO aqui, não é detalhe de estilo.
            #
            # O padrão de `wait_for_selector` é `state="visible"`, e um <option>
            # dentro de um <select> NUNCA é visível para o Playwright — não tem
            # caixa própria. Com o padrão, esta espera não falha "às vezes": ela
            # falha SEMPRE.
            #
            # Foi exatamente o que aconteceu (2026-08-04): a espera entrou
            # tolerante (try/except com log de debug) e ninguém notou, porque
            # `_find_country_doc_url` logo abaixo lê as options via
            # query_selector_all, que não exige visibilidade. Quando a espera
            # virou falha dura, TODOS os países passaram a abortar com "<select>
            # não apareceu" — enquanto o dump da página mostrava
            # `<select>: 2, <option>: 230`, ou seja, a página estava perfeita.
            try:
                page.wait_for_selector("select option", state="attached", timeout=10_000)
                return True
            except Exception:
                return False

        if not _garantir_select():
            _log.debug(
                "[EDISON] %s — sem <select> após o disclaimer (provável redirect "
                "para /about); voltando ao country-browser.",
                alpha3,
            )
            try:
                page.goto(
                    EDISON_COUNTRY_URL, wait_until="domcontentloaded", timeout=30_000
                )
            except PWTimeout:
                _log.warning(
                    "[EDISON] %s — timeout ao voltar ao country-browser.", alpha3
                )
                return None
            if not _garantir_select():
                _log.warning(
                    "[EDISON] %s — <select> de países não apareceu nem após "
                    "recarregar. Tratando como consulta inconclusiva.",
                    alpha3,
                )
                # None (e não []) de propósito: `consultar_pais_edisontd` só
                # cacheia lista vazia, e cachear isto marcaria o país como "sem
                # catálogo" para sempre por causa de uma falha de navegação.
                return None

        doc_url = _find_country_doc_url(page, alpha3)
        if not doc_url:
            _log.info("[EDISON] %s — país não encontrado no country-browser.", alpha3)
            return []

        # ── Passo 4: Navega para a página de documentos do país ───────────
        try:
            # Mesmo motivo do Passo 1: networkidle estourava por beacon de
            # analytics, não por página indisponível.
            resp = page.goto(doc_url, wait_until="domcontentloaded", timeout=30_000)
        except PWTimeout:
            _log.warning("[EDISON] Timeout ao carregar documentos de '%s' (%s).", alpha3, doc_url)
            return None

        if resp and resp.status in (403, 404):
            _log.info("[EDISON] '%s' — página não encontrada (%d).", alpha3, resp.status)
            return []

        # ── Passo 5: Extrai documentos ────────────────────────────────────
        # Confirmado navegando o site de verdade (2026-07): não é uma
        # tabela, é uma lista de <a href="/model-browser/{id}"> agrupados
        # sob headings (<h*>) como "National Passport:", "Diplomatic
        # Passport:", "Official Passport:" etc. Percorre o DOM em ordem
        # (via page.evaluate — mais confiável que tentar recriar isso com
        # query_selector, já que precisamos saber qual heading veio antes
        # de cada link) pra associar cada modelo ao heading mais recente.
        brutos = page.evaluate(
            """
            () => {
                const main = document.querySelector('main');
                if (!main) return [];
                const out = [];
                let heading = null;
                const walk = (node) => {
                    for (const el of node.children) {
                        if (/^H[1-6]$/.test(el.tagName)) {
                            heading = el.textContent.trim().replace(/:\\s*$/, '');
                        } else if (
                            el.tagName === 'A'
                            && el.getAttribute('href')
                            && el.getAttribute('href').includes('/model-browser/')
                        ) {
                            out.push({
                                heading: heading,
                                texto: el.textContent.trim(),
                                href: el.getAttribute('href'),
                            });
                        } else {
                            walk(el);
                        }
                    }
                };
                walk(main);
                return out;
            }
            """
        )

        for item in brutos:
            texto = (item.get("texto") or "").strip()
            href = (item.get("href") or "").strip()
            heading = (item.get("heading") or "").strip()
            if not href:
                continue

            model_id = href.rstrip("/").split("/")[-1]

            documentos.append({
                "codigo":     f"{alpha3}-{model_id}",
                # ID do registro no site. Sinal INDEPENDENTE de recência
                # ("cadastrado depois"), usado como desempate em
                # `_chave_recencia` quando a sequência empata.
                "model_id":   int(model_id) if str(model_id).isdigit() else None,
                "tipo_desc":  f"{heading} — {texto}".strip(" —"),
                "modelo":     None,   # preenchido no Passo 6 (página de detalhe)
                "ano_inicio": None,
                "ano_fim":    None,
                "fonte":      "edisontd",
                "url":        f"{EDISON_BASE}{href}" if href.startswith("/") else href,
                "url_detalhe": f"{EDISON_BASE}/document-details/{model_id}",
            })

        if not documentos:
            _log.debug("[EDISON] %s — nenhum documento extraído de %s.", alpha3, doc_url)

        # ── Passo 6: ano de cada modelo, na página de detalhe ─────────────
        # DESCOBERTA 2026-07-30: a listagem NÃO tem o ano. Os links
        # `/model-browser/{id}` envolvem a miniatura da imagem, então o texto
        # do link vem vazio — por isso os 335 documentos do relatório saíam
        # todos com `ano_inicio: null`, e todos os cards do Jira com "(ND)".
        # A regex de ano rodava sobre uma string que nunca teve ano.
        #
        # Confirmado ao vivo: o ano está na página individual, no campo
        # "Model:" (ex: "003 - Model 2025"), junto com "Country:" e
        # "Document type:". A URL canônica é /document-details/{id}
        # (/model-browser/{id} redireciona pra ela).
        #
        # Custo: 1 requisição extra por documento. Controlado por
        # EDISON_BUSCAR_ANO_DETALHE (desligável) e por um atraso curto entre
        # páginas, no mesmo espírito do resto do módulo.
        # FILTRO DE TIPO ANTES DO PASSO 6 — economia de ~85-90% do custo.
        #
        # Medido em 2026-07-31: Luxemburgo tem 49 links `/model-browser/`, dos
        # quais só 4-8 são passaporte. O Passo 6 abria a página de detalhe de
        # TODOS — carteira de habilitação, visto, autorização de residência,
        # carteira de identidade — com print full_page e até 4 downloads de
        # imagem full-res cada, e `enriquecer_paises_edisontd` DESCARTAVA tudo
        # isso 200 linhas depois, no filtro `apenas_passaportes`.
        #
        # Com o fallback PRADO → EdisonTD mandando 31 países da UE por aqui, o
        # desperdício deixou de ser acadêmico: a estimativa era de 2-7 HORAS e
        # ~5 GB de evidências por execução, ~90% jogado fora.
        #
        # O critério é o MESMO de `enriquecer_paises_edisontd` (mantidos em
        # sincronia de propósito): se aquele filtro mudar, este precisa mudar
        # junto, senão volta a pagar por documento que será descartado.
        alvos_detalhe = [d for d in documentos if _e_passaporte_desc(d.get("tipo_desc"))]
        truncado = False
        if EDISON_MAX_MODELOS_DETALHE > 0 and len(alvos_detalhe) > EDISON_MAX_MODELOS_DETALHE:
            _log.warning(
                "[EDISON] %s — %d passaportes, TRUNCANDO em %d. O 'ano de "
                "referência' passa a ser o mais alto entre os lidos, não entre "
                "todos — pode estar DESATUALIZADO. Aumente "
                "AKP_EDISON_MAX_MODELOS_DETALHE.",
                alpha3, len(alvos_detalhe), EDISON_MAX_MODELOS_DETALHE,
            )
            alvos_detalhe = alvos_detalhe[:EDISON_MAX_MODELOS_DETALHE]
            truncado = True

        if EDISON_BUSCAR_ANO_DETALHE and alvos_detalhe:
            # ── PASSADA 1: ano de TODOS os passaportes, sem baixar evidência ──
            #
            # Ler o ano é barato (carregar a página + ler texto). O caro é o
            # screenshot full_page e os downloads full-res. Separar as duas
            # coisas é o que permite afirmar "modelo mais recente" com verdade:
            # antes, com um teto no meio, o ano vinha do mais alto entre um
            # SUBCONJUNTO ARBITRÁRIO (a ordem da página não é por recência), e o
            # card afirmava com confiança um ano possivelmente desatualizado.
            _log.info(
                "[EDISON] %s — passada 1/2: lendo ano de %d passaporte(s) "
                "(de %d documento(s))...",
                alpha3, len(alvos_detalhe), len(documentos),
            )
            for doc in alvos_detalhe:
                info = _extrair_detalhe_modelo(
                    page, doc["url_detalhe"], alpha3, baixar_evidencia=False
                )
                if not info:
                    continue
                doc["modelo"] = info.get("modelo")
                doc["ano_inicio"] = info.get("ano")
                # Sequência do modelo no país — critério de recência (ver
                # `_RE_MODELO_SEQ`). O ano é complementar, não o eixo principal.
                doc["modelo_seq"] = info.get("seq")
                doc["url_fonte"] = info.get("url_fonte")
                doc["verificado_em"] = info.get("capturado_em")
                doc["imagens_referencia"] = {}
                doc["print_evidencia"] = None
                doc["ano_possivelmente_incompleto"] = truncado
                # `tipo_desc` da listagem é só a categoria ("National
                # Passport"). Com o campo Model o rótulo fica utilizável.
                if info.get("modelo"):
                    doc["tipo_desc"] = f"{doc['tipo_desc']} — {info['modelo']}".strip(" —")
                if EDISON_ATRASO_DETALHE_S > 0:
                    time.sleep(EDISON_ATRASO_DETALHE_S + random.uniform(0, 0.4))

            com_ano = sum(1 for d in alvos_detalhe if d.get("ano_inicio"))
            _log.info(
                "[EDISON] %s — ano obtido em %d/%d passaporte(s).",
                alpha3, com_ano, len(alvos_detalhe),
            )

            # ── PASSADA 2: evidência só dos modelos que virarão referência ────
            #
            # Só o passaporte MAIS RECENTE é usado como referência no card (ver
            # `_anos_sugeridos_por_pais`), então baixar print e imagens dos
            # outros é trabalho que nunca chega a card nenhum.
            #
            # A ordenação precisa casar EXATAMENTE com a de
            # `_anos_sugeridos_por_pais`, senão baixamos a evidência de um modelo
            # e o card escolhe outro — que ficaria sem imagem nenhuma. Critério:
            # sequência do modelo primeiro (sempre presente, monotônica por
            # país), ano só como desempate. Ver `_RE_MODELO_SEQ` para o caso da
            # Bulgária, que motivou isto.
            if EDISON_CAPTURAR_EVIDENCIA or EDISON_BAIXAR_IMAGENS:
                ordenados = sorted(alvos_detalhe, key=_chave_recencia, reverse=True)
                com_evidencia = (
                    ordenados[:EDISON_MODELOS_COM_EVIDENCIA]
                    if EDISON_MODELOS_COM_EVIDENCIA > 0
                    else ordenados
                )
                _log.info(
                    "[EDISON] %s — passada 2/2: baixando evidência de %d "
                    "modelo(s) — seq %s, ano %s...",
                    alpha3, len(com_evidencia),
                    [d.get("modelo_seq") for d in com_evidencia],
                    [d.get("ano_inicio") for d in com_evidencia],
                )
                for doc in com_evidencia:
                    info = _extrair_detalhe_modelo(
                        page, doc["url_detalhe"], alpha3, baixar_evidencia=True
                    )
                    if not info:
                        continue
                    doc["print_evidencia"] = info.get("print")
                    doc["imagens_referencia"] = info.get("imagens_referencia") or {}
                    doc["verificado_em"] = info.get("capturado_em")
                    if EDISON_ATRASO_DETALHE_S > 0:
                        time.sleep(EDISON_ATRASO_DETALHE_S + random.uniform(0, 0.4))
        elif EDISON_BUSCAR_ANO_DETALHE and documentos:
            _log.warning(
                "[EDISON] %s — %d documento(s) na listagem, nenhum reconhecido "
                "como passaporte. Nenhum ano/imagem será extraído. Rótulos: %s",
                alpha3, len(documentos),
                [(d.get("tipo_desc") or "")[:40] for d in documentos][:8],
            )

    except Exception as exc:
        _log.error("[EDISON] Erro inesperado ao consultar '%s': %s", alpha3, exc)
        return None
    finally:
        if _dono_do_navegador:
            if _browser is not None:
                _browser.close()
            if _pw is not None:
                _pw.stop()

    return documentos


# ─── TASKS PREFECT ────────────────────────────────────────────────────────────

@task(
    name="consultar_pais_edisontd",
    retries=2,
    retry_delay_seconds=15,
    # Mesmo motivo do consultar_pais_prado (ver consulta_documentos.py):
    # `page` (Playwright Page, modo em lote) não é serializável, e sem
    # NO_CACHE o Prefect solta um traceback grande (inofensivo, mas ruidoso)
    # a cada país tentando computar uma chave de cache com esse parâmetro.
    cache_policy=NO_CACHE,
)
def consultar_pais_edisontd(
    alpha3: str,
    cache_path: Optional[Path] = None,
    forcar_atualizacao: bool = False,
    page=None,
) -> Dict[str, Any]:
    """
    Consulta documentos de viagem de um país no EdisonTD.

    Usa cache local para evitar requisições repetidas.

    Args:
        page: Página do Playwright já aberta, opcional — repassada pra
              `_scrape_edison` pra reaproveitar um navegador compartilhado
              entre vários países (ver `enriquecer_paises_edisontd`).

    Retorna dict com ``alpha3``, ``documentos``, ``total``, ``fonte``.
    """
    logger = get_run_logger()
    alpha3 = alpha3.upper()
    cache_path = Path(cache_path) if cache_path else PATH_EDISON_CACHE
    cache = _load_cache(cache_path)

    if not forcar_atualizacao and alpha3 in cache:
        entrada = cache[alpha3]
        logger.info(
            "[EDISON] %s — cache (atualizado em %s): %d doc(s).",
            alpha3,
            str(entrada.get("atualizado_em", "?"))[:10],
            len(entrada.get("documentos", [])),
        )
        return entrada

    logger.info("[EDISON] %s — buscando online...", alpha3)
    documentos = _scrape_edison(alpha3, page=page)

    if documentos is None:
        logger.warning(
            "[EDISON] %s — falha na consulta (Playwright indisponível, "
            "credenciais ausentes ou site inacessível).",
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
        "fonte":         "edisontd",
    }

    # Resultado VAZIO não é cacheado — mesma proteção que já existe no PRADO
    # (ver o comentário longo em consulta_documentos.py, `consultar_pais_prado`).
    #
    # POR QUE ISSO PASSOU A IMPORTAR AQUI (2026-07-31): antes, o EdisonTD só
    # recebia países escolhidos justamente por terem catálogo, e cachear um
    # vazio era inofensivo. Com o fallback PRADO → EdisonTD, os 31 países da UE
    # passaram a entrar por este caminho — e `_scrape_edison` devolve `[]` (não
    # `None`) também em falha TRANSITÓRIA, por exemplo quando o `<select>` de
    # países não carrega e `_find_country_doc_url` volta vazio.
    #
    # Cacheando, uma indisponibilidade momentânea do EdisonTD congelaria a
    # cobertura europeia para sempre: o país nunca mais seria reconsultado. É
    # exatamente o bug que já foi corrigido do lado do PRADO — não vale a pena
    # reintroduzi-lo pela porta do fallback.
    if not documentos:
        logger.warning(
            "[EDISON] %s — 0 documento(s). NÃO cacheado: pode ser falha "
            "transitória (disclaimer não dispensado, <select> de países não "
            "carregado) e não país sem catálogo. Será tentado de novo.",
            alpha3,
        )
        return entrada

    cache[alpha3] = entrada
    _save_cache(cache_path, cache)

    logger.info("[EDISON] %s — %d documento(s) encontrado(s).", alpha3, len(documentos))
    return entrada


@task(name="enriquecer_paises_edisontd")
def enriquecer_paises_edisontd(
    paises: List[str],
    cache_path: Optional[Path] = None,
    apenas_passaportes: bool = True,
    forcar_atualizacao: bool = False,
    atraso_entre_paises_s: float = 2.0,
) -> Dict[str, Any]:
    """
    Consulta o EdisonTD para uma lista de países e retorna os resultados.

    Reaproveita UM ÚNICO navegador/contexto Playwright pra todo o lote, em
    vez de abrir um novo por país (ver `_scrape_edison`). Com um navegador
    por país, o disclaimer do EdisonTD precisaria ser dispensado N vezes
    seguidas vindas do mesmo IP — com o contexto compartilhado, isso só
    acontece uma vez por lote. Um pequeno atraso (`atraso_entre_paises_s`)
    entre consultas reais (não entre hits de cache) reduz ainda mais esse
    padrão de requisições em rajada.

    Parâmetros
    ----------
    paises:
        Lista de códigos Alpha-3 ICAO a consultar.
    apenas_passaportes:
        Se True, filtra apenas documentos cujo tipo_desc contenha "passport"
        (case-insensitive). Ajuste conforme a nomenclatura real do EdisonTD.
    forcar_atualizacao:
        Se True, ignora cache pra todos os países do lote.
    atraso_entre_paises_s:
        Pausa entre países que exigem consulta online de verdade. 0 desativa.
    """
    logger = get_run_logger()

    if not paises:
        logger.info("[EDISON] Nenhum país para consultar.")
        return {}

    logger.info(
        "[EDISON] Iniciando consulta para %d país(es): %s",
        len(paises), ", ".join(paises),
    )

    cp = Path(cache_path) if cache_path else PATH_EDISON_CACHE
    cache_atual = _load_cache(cp)

    def _precisa_rede(a: str) -> bool:
        return forcar_atualizacao or a.upper() not in cache_atual

    resultados: Dict[str, Any] = {}
    total = len(paises)

    # Só abre navegador se ao menos um país do lote realmente precisar de
    # consulta online.
    algum_precisa_rede = any(_precisa_rede(a) for a in paises)
    pw = None
    browser = None
    ctx = None

    if algum_precisa_rede and _playwright_disponivel():
        from playwright.sync_api import sync_playwright

        pw = sync_playwright().start()
        browser = pw.chromium.launch(headless=True)
        ctx = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            locale="en-US",
        )

    try:
        for i, alpha3 in enumerate(paises, 1):
            precisa_rede = _precisa_rede(alpha3)
            page = ctx.new_page() if (ctx is not None and precisa_rede) else None
            try:
                resultado = consultar_pais_edisontd(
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
                    if _e_passaporte_desc(d.get("tipo_desc"))
                ]
                resultado["total"] = len(resultado["documentos"])

            resultados[alpha3] = resultado
            logger.info(
                "[EDISON] (%d/%d) %s — %d passaporte(s).",
                i, total, alpha3, resultado["total"],
            )

            if precisa_rede and i < total and atraso_entre_paises_s > 0:
                time.sleep(atraso_entre_paises_s + random.uniform(0, 1.0))
    finally:
        if browser is not None:
            browser.close()
        if pw is not None:
            pw.stop()

    com_docs = sum(1 for r in resultados.values() if r["total"] > 0)
    logger.info(
        "[EDISON] Consulta concluída: %d/%d países com passaportes encontrados.",
        com_docs, total,
    )
    return resultados


@task(name="gerar_relatorio_edisontd")
def gerar_relatorio_edisontd(
    resultados: Dict[str, Any],
    output_path: Optional[Path] = None,
) -> None:
    """Salva os resultados da consulta EdisonTD em JSON para auditoria."""
    from pipeline.config import REPORTS_DIR

    logger = get_run_logger()
    out = Path(output_path) if output_path else REPORTS_DIR / "edison_paises.json"
    out.parent.mkdir(parents=True, exist_ok=True)

    # MESCLA em vez de sobrescrever — ver a justificativa detalhada em
    # `gerar_relatorio_prado`. Aqui o risco é ainda maior: com o fallback
    # PRADO → EdisonTD, esta task passa a ser chamada até QUATRO vezes numa
    # execução (países novos, fallback dos novos, pendentes, fallback dos
    # pendentes). Sobrescrevendo, só a última leva sobreviveria no relatório.
    consolidado: Dict[str, Any] = {}
    if out.exists():
        try:
            anterior = json.loads(out.read_text(encoding="utf-8"))
            if isinstance(anterior, dict):
                consolidado.update(anterior)
        # ValueError cobre JSONDecodeError E UnicodeDecodeError (arquivo com
        # byte inválido em UTF-8 estoura no read_text, não no json.loads).
        except (ValueError, OSError) as exc:
            logger.warning(
                "[EDISON] Relatório existente ilegível (%s) — será recriado. %s",
                out, exc,
            )
    novos = len([a for a in (resultados or {}) if a not in consolidado])
    consolidado.update(resultados or {})

    out.write_text(
        json.dumps(consolidado, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    logger.info(
        "[EDISON] Relatório salvo em %s (%d país(es) no total, %d novo(s)).",
        out, len(consolidado), novos,
    )
