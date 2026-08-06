r"""
Popula/atualiza as evidências do EdisonTD (ano, print, imagens de referência)
mesclando no cache e no relatório, sem apagar o que já existe.

POR QUE ESTE SCRIPT EXISTE
==========================

Dois problemas distintos, ambos com o mesmo sintoma no card ("Ano de
referência: indisponível", "Link verificável: N/D", nenhuma imagem anexada):

1. CACHE ANTIGO NÃO GANHA AS IMAGENS NOVAS.
   `consultar_pais_edisontd` devolve a entrada do cache sem checar versão de
   schema (consulta_edisontd.py, hit de cache). Países consultados ANTES da
   inclusão de `imagens_referencia` continuam sem a chave para sempre, porque
   o pipeline nunca passa `forcar_atualizacao=True`. A feature nasce inerte.

2. OS PAÍSES DO PRADO ESTÃO SEM NENHUMA FONTE.
   `PAISES_PRADO` (config.py) manda 62 países — toda a UE mais EEA, micro-estados,
   candidatos e parceiros bilaterais, incluindo LUX — exclusivamente para o
   PRADO, e o PRADO está bloqueado por bot-check (limitação conhecida, xfail em
   tests/test_prado_edisontd_smoke.py). O roteamento em flows/full_pipeline.py é
   `in` / `not in`, sem fallback: se o PRADO volta vazio, ninguém tenta o
   EdisonTD. (Os 31 que aparecem em prado_paises_novos.json são só os que já
   chegaram a ser consultados, todos com `total: 0`.)

   Pior: `prado_paises_novos.json` grava o vazio como se fosse resposta
   (`"documentos": [], "total": 0, "fonte": "prado"`). Então o card diz "fonte:
   nenhuma" em vez de "fonte indisponível" — o analista não tem como saber que
   houve uma tentativa falhada.

   VERIFICADO AO VIVO (2026-07-31): o EdisonTD lista 230 países, incluindo
   Luxembourg (/document-type-browser/521, 49 modelos), França, Alemanha,
   Itália, Portugal, Espanha, Holanda e Polônia. Modelos de LUX publicam
   "UV reaction front/back" e "Security feature back (1)/(2)". Ou seja: a
   divisão "EdisonTD = só países fora da UE" é CONVENÇÃO NOSSA, não limitação
   da fonte. O Brasil, aliás, está nas duas (ver docstring do teste-canário).

   Este script permite preencher esses países via EdisonTD JÁ, sem esperar a
   mudança de roteamento no pipeline.

SEGURANÇA (o motivo do cuidado com merge)
-----------------------------------------
`gerar_relatorio_edisontd` faz `write_text(json.dumps(resultados))` — sobrescreve
o arquivo INTEIRO. Rodar a task só com os 31 países do PRADO APAGARIA os 30
países que já estão lá. Este script nunca sobrescreve: carrega o que existe,
atualiza as chaves dos países processados e grava de volta, com backup datado.

USO
---
    # ver o plano, sem tocar em nada e sem acessar a rede
    .\.venv\Scripts\python.exe scripts\migrar_evidencias_edisontd.py --dry-run --cache-antigo

    # (1) países já cacheados que estão sem imagens de referência
    .\.venv\Scripts\python.exe scripts\migrar_evidencias_edisontd.py --cache-antigo

    # (2) os países do PRADO, que hoje não têm fonte nenhuma
    .\.venv\Scripts\python.exe scripts\migrar_evidencias_edisontd.py --paises-prado

    # países específicos
    .\.venv\Scripts\python.exe scripts\migrar_evidencias_edisontd.py LUX FRA DEU

    # comece pequeno para validar antes do lote inteiro
    .\.venv\Scripts\python.exe scripts\migrar_evidencias_edisontd.py --paises-prado --limite 2

É RETOMÁVEL: países já migrados (presentes no cache e com imagens) são pulados
por padrão, então dá para rodar `--paises-prado --limite 10` várias vezes e
avançar 10 países a cada vez, sem refazer os anteriores. `--refazer` desliga esse
comportamento e reconsulta tudo.

Cada país consultado abre a página de detalhe dos passaportes (para ler o ano e
baixar as imagens), então o lote completo é demorado — rodar em blocos com
`--limite` deixa você acompanhar o progresso e parar quando quiser.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import (  # noqa: E402
    EDISON_BAIXAR_IMAGENS,
    EDISON_BUSCAR_ANO_DETALHE,
    EVIDENCIAS_DIR,
    PAISES_PRADO,
    PATH_EDISON_CACHE,
    REPORTS_DIR,
)
from pipeline.tasks.consulta_edisontd import (  # noqa: E402
    _chave_recencia,
    _e_passaporte_desc,
    _scrape_edison,
)

RELATORIO = REPORTS_DIR / "edison_paises.json"

# Mesmo filtro de `enriquecer_paises_edisontd`: o CACHE guarda todos os
# documentos, o RELATÓRIO guarda só passaportes. Reusa a função do módulo em vez
# de reimplementar — é ela que exclui "Seaman's Book/Passport/Certificate", que
# contém a palavra "Passport" mas é caderneta de marítimo.
def _e_passaporte(doc: dict) -> bool:
    return _e_passaporte_desc(doc.get("tipo_desc"))


def _ler_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        dados = json.loads(path.read_text(encoding="utf-8"))
        return dados if isinstance(dados, dict) else {}
    except (json.JSONDecodeError, OSError) as exc:
        print(f"  ! Não consegui ler {path.name}: {exc}")
        return {}


def _backup(path: Path) -> Path | None:
    """Copia o arquivo antes de alterar. Este JSON alimenta os cards."""
    if not path.exists():
        return None
    marca = datetime.now().strftime("%Y%m%d_%H%M%S")
    destino = path.with_suffix(f".{marca}.bak.json")
    shutil.copy2(path, destino)
    return destino


def _conta_imagens(entrada: dict) -> int:
    return sum(
        len(d.get("imagens_referencia") or {})
        for d in entrada.get("documentos") or []
    )


def _sem_imagens(entrada: dict) -> bool:
    """
    True se a entrada tem documentos mas nenhuma imagem de referência.

    É o marcador de "cacheado antes da feature existir". Um país cujos modelos
    genuinamente não publicam imagens vai aparecer aqui também e ser
    reconsultado uma vez — custo aceitável, e o resultado fica registrado.
    """
    docs = entrada.get("documentos") or []
    return bool(docs) and _conta_imagens(entrada) == 0


def _pronto(cache: dict, alpha3: str) -> bool:
    """
    True se o país já foi migrado com sucesso (está no cache e tem imagens).

    Como resultado vazio/falho NÃO é cacheado (ver `consultar_pais_edisontd`),
    presença no cache com imagens significa scraping bem-sucedido — é o que
    torna a migração RETOMÁVEL em blocos.
    """
    entrada = cache.get(alpha3)
    return bool(entrada) and _conta_imagens(entrada) > 0


def _alvos(args, cache: dict) -> tuple:
    """Devolve (paises_a_processar, quantos_foram_pulados)."""
    # País pedido explicitamente é sempre processado: se você digitou o código,
    # é porque quer aquele país agora, prontos ou não.
    if args.paises:
        return [p.upper() for p in args.paises], 0

    alvos: list = []
    if args.cache_antigo:
        alvos += sorted(a for a, e in cache.items() if _sem_imagens(e))
    if args.paises_prado:
        # Ordena para o lote ser reproduzível entre execuções.
        alvos += sorted(PAISES_PRADO)

    # Remove duplicatas preservando a ordem.
    vistos: set = set()
    unicos = [a for a in alvos if not (a in vistos or vistos.add(a))]

    # Pula os já migrados — é isto que permite rodar `--limite 10` várias vezes
    # e avançar de verdade, em vez de refazer sempre os mesmos primeiros países.
    # (`--cache-antigo` não é afetado: aquelas entradas, por definição, não têm
    # imagens, então nunca contam como prontas.)
    pulados = 0
    if not args.refazer:
        antes = len(unicos)
        unicos = [a for a in unicos if not _pronto(cache, a)]
        pulados = antes - len(unicos)

    if args.limite:
        unicos = unicos[: args.limite]
    return unicos, pulados


def main(argv: list) -> int:
    ap = argparse.ArgumentParser(
        description="Mescla evidências do EdisonTD no cache e no relatório.",
    )
    ap.add_argument("paises", nargs="*", help="Alpha-3 específicos (ex: LUX FRA)")
    ap.add_argument(
        "--cache-antigo", action="store_true",
        help="Países já no cache que estão sem imagens de referência",
    )
    ap.add_argument(
        "--paises-prado", action="store_true",
        help="Países de PAISES_PRADO (hoje sem fonte, PRADO bloqueado)",
    )
    ap.add_argument(
        "--limite", type=int, default=0,
        help="Processa no máximo N países (0 = todos)",
    )
    ap.add_argument(
        "--atraso", type=float, default=2.0,
        help="Pausa em segundos entre países (default 2.0)",
    )
    ap.add_argument(
        "--refazer", action="store_true",
        help="Reconsulta também os países já migrados (por padrão são pulados)",
    )
    ap.add_argument(
        "--dry-run", action="store_true",
        help="Mostra o plano e sai, sem acessar a rede nem gravar",
    )
    args = ap.parse_args(argv[1:])

    if not (args.paises or args.cache_antigo or args.paises_prado):
        ap.print_help()
        print("\nEscolha ao menos um: países explícitos, --cache-antigo ou --paises-prado.")
        return 2

    cache = _ler_json(PATH_EDISON_CACHE)
    relatorio = _ler_json(RELATORIO)
    alvos, pulados = _alvos(args, cache)

    print("=" * 74)
    print("MIGRAÇÃO DE EVIDÊNCIAS EDISONTD")
    print("=" * 74)
    print(f"Cache            : {PATH_EDISON_CACHE}  ({len(cache)} país(es))")
    print(f"Relatório        : {RELATORIO}  ({len(relatorio)} país(es))")
    print(f"Evidências       : {EVIDENCIAS_DIR}")
    print(f"Buscar ano       : {EDISON_BUSCAR_ANO_DETALHE}")
    print(f"Baixar imagens   : {EDISON_BAIXAR_IMAGENS}")
    if pulados:
        print(f"Já migrados (pulados): {pulados}  — use --refazer para reconsultar")
    print(f"Países a processar: {len(alvos)}")

    if not EDISON_BAIXAR_IMAGENS:
        print("\n! AKP_EDISON_BAIXAR_IMAGENS está desligado — nenhuma imagem")
        print("  de referência será baixada. Ligue antes de rodar de verdade.")

    if not alvos:
        print("\nNada a fazer: nenhum país corresponde aos critérios.")
        return 0

    print(f"\n{', '.join(alvos)}")

    if args.dry_run:
        print("\n[dry-run] Nada foi acessado nem gravado.")
        print("Detalhe do que cada país tem hoje no cache:")
        for a in alvos:
            e = cache.get(a)
            if e is None:
                print(f"  {a}: ausente do cache — será consultado do zero")
            else:
                print(
                    f"  {a}: {len(e.get('documentos') or [])} doc(s), "
                    f"{_conta_imagens(e)} imagem(ns) de referência"
                )
        return 0

    bkp_cache = _backup(PATH_EDISON_CACHE)
    bkp_rel = _backup(RELATORIO)
    if bkp_cache:
        print(f"\nBackup do cache    : {bkp_cache.name}")
    if bkp_rel:
        print(f"Backup do relatório: {bkp_rel.name}")

    print("\n" + "-" * 74)
    ok, vazios, falhas = 0, 0, 0
    # Só o que ESTE run produziu. Na gravação final, relemos o disco e aplicamos
    # apenas estas chaves — ver o comentário em "gravação segura" mais abaixo.
    cache_novos: dict = {}
    rel_novos: dict = {}

    for i, alpha3 in enumerate(alvos, 1):
        print(f"[{i}/{len(alvos)}] {alpha3} ... ", end="", flush=True)

        # `forcar_atualizacao` não é parâmetro aqui porque não usamos
        # `consultar_pais_edisontd`: chamamos o scraper direto, então a consulta
        # é sempre online — que é exatamente o ponto da migração.
        try:
            documentos = _scrape_edison(alpha3)
        except Exception as exc:  # noqa: BLE001 — um país não pode derrubar o lote
            print(f"ERRO: {exc}")
            falhas += 1
            continue

        if documentos is None:
            print("falhou (site inacessível ou Playwright indisponível)")
            falhas += 1
            continue

        if not documentos:
            # NÃO grava o vazio no cache. `_scrape_edison` devolve `[]` também
            # em falha transitória (disclaimer não dispensado, `<select>` de
            # países não carregado), e cachear isso congelaria o país para
            # sempre — o mesmo bug já corrigido no PRADO e agora também em
            # `consultar_pais_edisontd`. Melhor reconsultar do que registrar
            # "não tem catálogo" com base numa consulta possivelmente falha.
            print("0 documento(s) — não cacheado (pode ser falha transitória)")
            vazios += 1
            continue

        # Cache: TODOS os documentos (igual a `consultar_pais_edisontd`).
        entrada_cache = {
            "alpha3": alpha3,
            "documentos": documentos,
            "total": len(documentos),
            "atualizado_em": datetime.now(timezone.utc).isoformat(),
            "fonte": "edisontd",
        }
        cache[alpha3] = entrada_cache
        cache_novos[alpha3] = entrada_cache

        # Relatório: só passaportes (igual a `enriquecer_paises_edisontd`).
        passaportes = [d for d in documentos if _e_passaporte(d)]
        entrada_rel = {
            "alpha3": alpha3,
            "documentos": passaportes,
            "total": len(passaportes),
            "atualizado_em": datetime.now(timezone.utc).isoformat(),
            "fonte": "edisontd",
        }
        relatorio[alpha3] = entrada_rel
        rel_novos[alpha3] = entrada_rel

        # Reusa `_chave_recencia` do scraper em vez de reimplementar. Já erramos
        # duas vezes por duplicar esse critério: primeiro o log calculava
        # `max(ano)` por conta e reportaria "1973" para a Bulgária mesmo com a
        # seleção corrigida; depois a ordenação por sequência pura fez a Bélgica
        # regredir. Uma única definição, importada, elimina a classe do erro.
        ref = max(passaportes, key=_chave_recencia, default=None) if passaportes else None
        n_imgs = sum(len(d.get("imagens_referencia") or {}) for d in passaportes)
        seq_txt = (ref or {}).get("modelo_seq")
        ano_txt = (ref or {}).get("ano_inicio")
        tipo_ref = (ref or {}).get("tipo_desc") or ""
        nacional = "nac" if "national passport" in tipo_ref.lower() else "outro"
        # Mostra o ID do registro porque é ele que ORDENA (ver `_chave_recencia`);
        # seq e ano ficam como informação, já que nenhum dos dois é cronológico.
        id_txt = (ref or {}).get("model_id")
        print(
            f"{len(documentos)} doc(s), {len(passaportes)} passaporte(s), "
            f"ref={nacional} id {id_txt if id_txt is not None else '—'}"
            f"/seq {seq_txt if seq_txt is not None else '—'}"
            f"/ano {ano_txt if ano_txt is not None else '—'}, "
            f"{n_imgs} imagem(ns)"
        )
        ok += 1

        if i < len(alvos) and args.atraso > 0:
            time.sleep(args.atraso)

    # ── Gravação segura contra escrita concorrente ────────────────────────────
    #
    # POR QUE RELER O DISCO AGORA (2026-07-31): o pipeline também escreve nestes
    # dois arquivos (`consultar_pais_edisontd` grava o cache por país;
    # `gerar_relatorio_edisontd` grava o relatório). Se o pipeline rodar em
    # paralelo com este script — o que ACONTECEU —, gravar aqui o snapshot que
    # carregamos no início APAGARIA todo país que o pipeline escreveu enquanto
    # raspávamos. São minutos de janela.
    #
    # A correção é gravar por chave, não por snapshot: relê o que está no disco
    # agora e aplica somente os países que ESTE run produziu. Não é atômico (não
    # há lock), mas elimina a perda de dados no caso realista — dois processos
    # mexendo em países diferentes.
    def _gravar_mesclando(path: Path, novos: dict) -> int:
        atual = _ler_json(path)
        externos = len([k for k in atual if k not in novos])
        atual.update(novos)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(atual, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        return externos

    _gravar_mesclando(PATH_EDISON_CACHE, cache_novos)
    _gravar_mesclando(RELATORIO, rel_novos)
    cache = _ler_json(PATH_EDISON_CACHE)
    relatorio = _ler_json(RELATORIO)

    print("-" * 74)
    print(f"Com documentos: {ok}   Sem catálogo: {vazios}   Falhas: {falhas}")
    print(f"Cache agora com {len(cache)} país(es); relatório com {len(relatorio)}.")
    if ok:
        print("\nO relatório é o que alimenta os cards (_anos_sugeridos_por_pais).")
        print("Os próximos cards desses países já saem com ano, link e imagens.")
    return 0 if falhas == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
