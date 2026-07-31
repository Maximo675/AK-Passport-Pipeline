"""
Testes da quarentena de artefatos (pipeline/tasks/quarentena.py).

O ponto central que estes testes protegem: descartar um documento ruim tem que
ser EFETIVO (o artefato não volta na próxima execução) e ESPECÍFICO (descartar
uma captura ruim não pode cegar o pipeline para outras capturas do mesmo
modelo de passaporte, nem para o país inteiro).

Sem rede e sem banco — cada teste usa seu próprio arquivo de registro em
tmp_path via o parâmetro `path`.

    .\\.venv\\Scripts\\python.exe -m pytest tests/test_quarentena.py -v
"""
from __future__ import annotations

import json

from pipeline.tasks import quarentena


def _registro(tmp_path):
    return tmp_path / "quarentena.json"


# ─── BÁSICO ───────────────────────────────────────────────────────────────────

def test_registro_inexistente_e_vazio(tmp_path):
    assert quarentena.carregar(_registro(tmp_path)) == {}
    assert quarentena.nomes_em_quarentena(_registro(tmp_path)) == set()


def test_adicionar_e_consultar(tmp_path):
    p = _registro(tmp_path)
    quarentena.adicionar(
        "AUS_ICAO_Ak_Err_12_178.zip",
        motivo=quarentena.MOTIVO_QUALIDADE,
        detalhes=["camadas com dimensões divergentes"],
        path=p,
    )

    assert quarentena.esta_em_quarentena("AUS_ICAO_Ak_Err_12_178.zip", path=p)
    entrada = quarentena.carregar(p)["AUS_ICAO_Ak_Err_12_178.zip"]
    assert entrada["motivo"] == quarentena.MOTIVO_QUALIDADE
    assert entrada["detalhes"] == ["camadas com dimensões divergentes"]
    assert entrada["ocorrencias"] == 1
    assert entrada["primeira_vez_em"] and entrada["atualizado_em"]


def test_adicionar_e_idempotente_e_conta_ocorrencias(tmp_path):
    """Re-adicionar não duplica — atualiza e incrementa o contador."""
    p = _registro(tmp_path)
    quarentena.adicionar("X_ICAO_Ak_Err_12_1.zip", motivo="a", path=p)
    quarentena.adicionar("X_ICAO_Ak_Err_12_1.zip", motivo="b", path=p)

    registro = quarentena.carregar(p)
    assert len(registro) == 1
    entrada = registro["X_ICAO_Ak_Err_12_1.zip"]
    assert entrada["ocorrencias"] == 2
    assert entrada["motivo"] == "b"
    # A primeira data é preservada, a de atualização muda.
    assert entrada["primeira_vez_em"] <= entrada["atualizado_em"]


def test_detalhes_preservados_ao_readicionar_sem_detalhes(tmp_path):
    p = _registro(tmp_path)
    quarentena.adicionar("A.zip", motivo="q", detalhes=["motivo original"], path=p)
    quarentena.adicionar("A.zip", motivo="q", path=p)
    assert quarentena.carregar(p)["A.zip"]["detalhes"] == ["motivo original"]


def test_remover(tmp_path):
    p = _registro(tmp_path)
    quarentena.adicionar("A.zip", motivo="q", path=p)

    assert quarentena.remover("A.zip", path=p) is True
    assert quarentena.esta_em_quarentena("A.zip", path=p) is False
    # Remover de novo não explode, só informa que não havia nada.
    assert quarentena.remover("A.zip", path=p) is False


def test_usa_apenas_nome_base_ignorando_caminho(tmp_path):
    """Aceita caminho completo mas indexa pelo nome do arquivo."""
    p = _registro(tmp_path)
    quarentena.adicionar(r"C:\downloads\AUS\A.zip", motivo="q", path=p)

    assert quarentena.esta_em_quarentena("A.zip", path=p)
    assert quarentena.esta_em_quarentena("/outra/pasta/A.zip", path=p)
    assert list(quarentena.carregar(p)) == ["A.zip"]


# ─── FILTRAGEM DE LOTE ────────────────────────────────────────────────────────

def test_filtrar_separa_liberados_de_bloqueados(tmp_path):
    p = _registro(tmp_path)
    quarentena.adicionar("RUIM.zip", motivo="q", path=p)

    r = quarentena.filtrar(["BOM1.zip", "RUIM.zip", "BOM2.zip"], path=p)

    assert r["liberados"] == ["BOM1.zip", "BOM2.zip"]
    assert r["em_quarentena"] == ["RUIM.zip"]


def test_filtrar_sem_quarentena_libera_tudo(tmp_path):
    r = quarentena.filtrar(["A.zip", "B.zip"], path=_registro(tmp_path))
    assert r["liberados"] == ["A.zip", "B.zip"]
    assert r["em_quarentena"] == []


def test_descarte_nao_afeta_outras_capturas_do_mesmo_modelo(tmp_path):
    """
    Regressão de escopo: a chave é o NOME do artefato, não (país,tipo,subtipo).
    Descartar uma captura ruim de AUS/ICAO/Ak não pode bloquear outra captura
    do MESMO modelo — senão o descarte cegaria o pipeline pro modelo inteiro.
    """
    p = _registro(tmp_path)
    quarentena.adicionar("AUS_ICAO_Ak_Err_12_111.zip", motivo="q", path=p)

    r = quarentena.filtrar(
        ["AUS_ICAO_Ak_Err_12_111.zip", "AUS_ICAO_Ak_Err_12_222.zip"], path=p
    )

    assert r["em_quarentena"] == ["AUS_ICAO_Ak_Err_12_111.zip"]
    assert r["liberados"] == ["AUS_ICAO_Ak_Err_12_222.zip"], (
        "outra captura do mesmo modelo foi bloqueada indevidamente"
    )


# ─── ROBUSTEZ ─────────────────────────────────────────────────────────────────

def test_registro_corrompido_nao_derruba(tmp_path):
    """
    Quarentena ilegível é tratada como vazia: no pior caso o artefato é
    reprocessado (comportamento antigo), nunca uma exceção no meio do pipeline.
    """
    p = _registro(tmp_path)
    p.write_text("{isso nao e json valido", encoding="utf-8")

    assert quarentena.carregar(p) == {}
    assert quarentena.filtrar(["A.zip"], path=p)["liberados"] == ["A.zip"]


def test_registro_com_formato_inesperado_e_tratado_como_vazio(tmp_path):
    p = _registro(tmp_path)
    p.write_text(json.dumps(["lista", "em vez de", "objeto"]), encoding="utf-8")
    assert quarentena.carregar(p) == {}


def test_arquivo_gerado_e_json_legivel(tmp_path):
    """O registro é para auditoria humana — precisa abrir e ler sem ferramenta."""
    p = _registro(tmp_path)
    quarentena.adicionar("A.zip", motivo="descarte_manual", origem="maximo", path=p)

    dados = json.loads(p.read_text(encoding="utf-8"))
    assert dados["A.zip"]["origem"] == "maximo"
