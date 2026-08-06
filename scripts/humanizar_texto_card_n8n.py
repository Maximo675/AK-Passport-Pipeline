r"""
Reescreve o título e o corpo do card nos dois nós de Code do workflow n8n.

POR QUE UM SCRIPT, E NÃO EDITAR O JSON NA MÃO
=============================================
O `jsCode` de cada nó é UMA linha de milhares de caracteres dentro do JSON, com
todo `\n` e toda aspa escapados. Editar isso à mão é como fazer cirurgia por
buraco de agulha: um escape errado corrompe o arquivo inteiro e o n8n não abre.

Aqui o JavaScript é escrito em string normal de Python e o `json.dump` cuida do
escape. Também dá para rodar de novo depois de ajustar o texto, sem risco.

O QUE MUDA (pedido do usuário em 2026-08-06)
--------------------------------------------
1. TÍTULO — antes: "[AK-PASS] AGO — P Subtipo 3 (2025) — País Não Treinado".
   Dava para ver de longe que foi máquina que escreveu, e ninguém sabe que AGO é
   Angola. Agora: "Angola — passaporte modelo 2025 ainda não treinado".
2. CORPO — os blocos "== ... ==" e termos como `hash_perceptual`,
   `ano_desconhecido` e "Artefato de origem (bucket OCI)" viram português
   corrente, e o que é técnico desce para uma seção de rastreabilidade no fim.

Nada de informação foi removido: só renomeado e reordenado. A sigla do país
continua no corpo e como label do Jira, porque é ela que aparece nos nomes de
arquivo.

USO
---
    .\.venv\Scripts\python.exe scripts\humanizar_texto_card_n8n.py
    .\.venv\Scripts\python.exe scripts\humanizar_texto_card_n8n.py --dry-run
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
WORKFLOW = RAIZ / "n8n" / "ak_passport_marcas_workflow.json"

# ─── Trechos compartilhados pelos dois nós ────────────────────────────────────

_CABECALHO_JS = """var ai = $input.item.json;
var gap = ai.gap || {};
var cod = (gap.cod || 'XX').toUpperCase();
var pais = gap.pais_nome || cod;
var tipo = gap.tipo || 'P';
var sub = gap.subtipo || '1';
var ano = gap.ano || null;
var ano_txt = ano || 'não identificado';
var treinado = gap.ano_treinado ? String(gap.ano_treinado) : 'nunca treinado';

// Alinha rótulo e valor em colunas para o card ficar legível de relance.
function linha(rotulo, valor) {
  var pontos = '.'.repeat(Math.max(2, 22 - rotulo.length));
  return '  ' + rotulo + ' ' + pontos + ' ' + (valor === null || valor === undefined || valor === '' ? '—' : valor);
}

var ref_ano;
if (gap.ano_sugerido_externo) {
  ref_ano = String(gap.ano_sugerido_externo);
} else if (gap.fonte_ano_sugerido) {
  ref_ano = 'a fonte não publica ano para este modelo';
} else {
  ref_ano = 'nenhuma fonte externa encontrada para este país';
}

var imagens = gap.imagens_referencia_externa || [];
"""

_BLOCO_DOCUMENTO_JS = """
var doc = [
  'O QUE SABEMOS DESTE DOCUMENTO',
  linha('País', pais + ' (' + cod + ')'),
  linha('Tipo', 'passaporte ' + tipo + ', subtipo ' + sub),
  linha('Ano do arquivo', ano_txt),
  linha('Já treinado?', treinado),
  linha('Emissão declarada', gap.date_issue_ocr),
  linha('Validade declarada', gap.date_expiry_ocr),
  linha('Arquivo', ai.filename || gap.filename),
  '',
  'REFERÊNCIA OFICIAL DA FONTE',
  linha('Fonte', gap.fonte_ano_sugerido || 'nenhuma'),
  linha('Modelo', gap.modelo_sugerido_externo),
  linha('Ano de referência', ref_ano),
  linha('Link para conferir', gap.url_fonte_externa),
  linha('Verificado em', gap.verificado_em),
  linha('Imagens anexadas', imagens.length ? imagens.join(', ') : 'nenhuma publicada pela fonte'),
  '',
  'COMO USAR ESTA REFERÊNCIA',
  '  Compare as marcas de segurança do documento com as imagens oficiais',
  '  anexadas. Se o documento exibe uma marca que só existe em um modelo mais',
  '  NOVO do que a data de emissão declarada acima, há anacronismo: ele não',
  '  poderia ter sido emitido naquela data. Foi assim que uma falsificação foi',
  '  identificada na conferência manual.',
  '',
  '  O ano de referência é o do passaporte mais recente catalogado para o país,',
  '  não uma leitura do documento em mãos — confirme na anotação. Quando a fonte',
  '  não publica o ano, as imagens continuam válidas para a comparação.',
  '',
  '  Esta análise reúne as provas e aponta contradições; ela não conclui se o',
  '  documento é autêntico. Essa conclusão é sua.',
];
"""

_RASTREABILIDADE_JS = """
var rastro = [
  '',
  'RASTREABILIDADE',
  linha('Arquivo de origem', gap.artefato),
  linha('Identificador da imagem', gap.hash_perceptual),
  linha('Confirmado na fonte', gap.confirmado_externamente ? ('sim, via ' + String(gap.fonte_confirmacao || '?').toUpperCase()) : 'não'),
  linha('Motivo do registro', gap.motivo === 'ano_desconhecido' ? 'o ano do documento não foi identificado' : (gap.motivo === 'versao_mais_recente' ? 'versão mais recente que a treinada' : 'país ou modelo ainda não treinado')),
];
"""

# ─── Nó 1: caminho conclusivo ("Prepara Dados Jira") ──────────────────────────

JS_CONCLUSIVO = _CABECALHO_JS + """
var titulo_motivo = gap.motivo === 'versao_mais_recente'
  ? 'versão mais recente que a treinada'
  : 'ainda não treinado';
var summary = pais + ' — passaporte ' + (ano ? 'modelo ' + ano : 'sem ano identificado') + ' ' + titulo_motivo;

var abertura = [
  'Passaporte de ' + pais + ' que ' + (gap.motivo === 'versao_mais_recente'
    ? 'é mais recente do que o modelo já treinado na base.'
    : 'ainda não está na base de treinamento.'),
  '',
];
""" + _BLOCO_DOCUMENTO_JS + """
var analise = [
  '',
  'ANÁLISE AUTOMÁTICA DA CAPTURA UV',
  linha('Conclusão', ai.classificacao),
  linha('Confiança', (ai.confianca !== undefined && ai.confianca !== null) ? ai.confianca + '%' : null),
  linha('Qualidade da captura', ai.qualidade_captura),
  linha('Marcas detectadas', (ai.marcas_detectadas || []).join(', ')),
  linha('Marcas ausentes', (ai.marcas_faltando || []).join(', ')),
  linha('Marcas novas', (ai.marcas_extras || []).join(', ')),
  '',
  '  ' + (ai.descricao || ''),
];
if (ai.recomendacao) { analise.push('', '  Recomendação: ' + ai.recomendacao); }

var busca_ano = [];
if (gap.motivo === 'ano_desconhecido') {
  busca_ano = gap.ano_sugerido
    ? ['', 'BUSCA COMPLEMENTAR DO ANO',
       linha('Ano sugerido', gap.ano_sugerido + ' (confiança ' + (gap.confianca_ano || '?') + ')'),
       linha('Fontes', (gap.citacoes_ano || []).join(', '))]
    : ['', 'BUSCA COMPLEMENTAR DO ANO',
       '  Não foi possível determinar o ano automaticamente.'];
}

var acao = [
  '',
  'O QUE FAZER',
  ai.classificacao === 'MODELO_NOVO'
    ? '  Passaporte novo confirmado: executar o fluxo do dpf-database-generator\\n  para treinar o modelo.'
    : '  Conferir manualmente e confirmar se precisa de treinamento.',
];
""" + _RASTREABILIDADE_JS + """
var linhas = abertura.concat(doc).concat(analise).concat(busca_ano).concat(acao).concat(rastro);

return [{ json: {
  summary: summary,
  description: linhas.join('\\n'),
  labels: [cod, 'passport-uv', (ai.classificacao || 'inconclusivo').toLowerCase()],
  classificacao: ai.classificacao,
  cod: cod,
  ano: ano || 'ND',
  filename: ai.filename || gap.filename
} }];"""

# ─── Nó 2: caminho inconclusivo ("Registra Pendência de Revisão") ─────────────

JS_REVISAO = _CABECALHO_JS + """
var summary = pais + ' — passaporte ' + (ano ? 'modelo ' + ano : 'sem ano identificado') + ' precisa de conferência';

var abertura = [
  'Passaporte de ' + pais + ' cuja análise automática das marcas de segurança',
  'não foi conclusiva. O documento em si pode estar bom — é a leitura das',
  'marcas que ficou incerta.',
  '',
];
""" + _BLOCO_DOCUMENTO_JS + """
var motivo = [
  '',
  'POR QUE A ANÁLISE NÃO FOI CONCLUSIVA',
  linha('Qualidade da captura', ai.qualidade_captura),
  linha('Problemas apontados', (ai.problemas_captura || []).join(', ')),
  '',
  '  ' + (ai.descricao || ''),
  '',
  '  O rascunho de anotação já foi gerado para este arquivo, então o trabalho',
  '  de anotação não está travado por esta pendência.',
];

var busca_ano = [];
if (gap.motivo === 'ano_desconhecido') {
  busca_ano = gap.ano_sugerido
    ? ['', 'BUSCA COMPLEMENTAR DO ANO',
       linha('Ano sugerido', gap.ano_sugerido + ' (confiança ' + (gap.confianca_ano || '?') + ')'),
       linha('Fontes', (gap.citacoes_ano || []).join(', '))]
    : ['', 'BUSCA COMPLEMENTAR DO ANO',
       '  Não foi possível determinar o ano automaticamente.'];
}

var acao = [
  '',
  'O QUE FAZER',
  '  Revisar o rascunho gerado e confirmar as marcas de segurança e o ano do',
  '  documento, usando as imagens de referência acima. Recapturar a imagem UV',
  '  apenas se a revisão confirmar que a captura é o problema.',
];
""" + _RASTREABILIDADE_JS + """
var linhas = abertura.concat(doc).concat(motivo).concat(busca_ano).concat(acao).concat(rastro);

return [{ json: {
  summary: summary,
  description: linhas.join('\\n'),
  labels: [cod, 'passport-uv', 'conferencia-pendente'],
  classificacao: 'REVISAO_MANUAL',
  cod: cod,
  ano: ano || 'ND',
  filename: ai.filename || gap.filename
} }];"""

NOVOS = {
    "Prepara Dados Jira": JS_CONCLUSIVO,
    "Registra Pendência de Revisão": JS_REVISAO,
}


def main(argv: list) -> int:
    ap = argparse.ArgumentParser(description="Humaniza o texto do card no n8n.")
    ap.add_argument("--dry-run", action="store_true", help="Mostra o que faria e sai")
    args = ap.parse_args(argv[1:])

    if not WORKFLOW.is_file():
        print(f"Workflow não encontrado: {WORKFLOW}")
        return 1

    dados = json.loads(WORKFLOW.read_text(encoding="utf-8"))
    nos = {n.get("name"): n for n in dados.get("nodes", [])}

    faltando = [nome for nome in NOVOS if nome not in nos]
    if faltando:
        print(f"Nós não encontrados no workflow: {faltando}")
        print(f"Nós existentes: {sorted(nos)}")
        return 1

    print("=" * 74)
    print("HUMANIZAR TEXTO DO CARD")
    print("=" * 74)
    for nome, js in NOVOS.items():
        antes = nos[nome].get("parameters", {}).get("jsCode", "")
        print(f"\n{nome}")
        print(f"  jsCode atual: {len(antes)} caracteres")
        print(f"  jsCode novo : {len(js)} caracteres")

    if args.dry_run:
        print("\n[dry-run] Nada foi gravado.")
        print("\nPrévia do título gerado (exemplos):")
        print("  Angola — passaporte modelo 2025 ainda não treinado")
        print("  Cabo Verde — passaporte sem ano identificado precisa de conferência")
        return 0

    marca = datetime.now().strftime("%Y%m%d_%H%M%S")
    bkp = WORKFLOW.with_suffix(f".{marca}.bak.json")
    shutil.copy2(WORKFLOW, bkp)
    print(f"\nBackup: {bkp.name}")

    for nome, js in NOVOS.items():
        nos[nome].setdefault("parameters", {})["jsCode"] = js

    WORKFLOW.write_text(
        json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"Gravado: {WORKFLOW}")
    print("\nAgora reimporte o workflow no n8n (ou cole o jsCode nos dois nós de Code).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
