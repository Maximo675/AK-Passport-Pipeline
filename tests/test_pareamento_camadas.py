"""
Testes do pareamento de camadas a partir dos ZIPs brutos da OCI
(`server._extrair_canais_do_mesmo_zip`).

Regressão principal: antes, cada canal (Wh/Uv/Ir) era buscado numa varredura
independente dos ZIPs do país, parando no primeiro que tivesse aquele canal.
Como as buscas eram separadas, o Wh podia sair de um ZIP e o Uv de outro — de
documentos DIFERENTES — gerando um PSD com camadas que não se correspondem
(sintoma visto no GIMP em `AUS_ICAO_Ak_Err_12_...`).

Sem rede e sem OCI: monta ZIPs sintéticos em tmp_path e aponta DOWNLOADS_DIR
para lá via monkeypatch.

    .\\.venv\\Scripts\\python.exe -m pytest tests/test_pareamento_camadas.py -v
"""
from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from pipeline.api import server
from pipeline.tasks.validation_tasks import classificar_canal


def _criar_zip(destino: Path, canais: dict) -> Path:
    """
    Cria um ZIP com um BMP por canal. `canais` é {"Wh": b"...", ...} — o valor
    é o conteúdo, usado nos testes para identificar de qual ZIP veio o arquivo.
    """
    destino.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(destino, "w") as zf:
        for canal, conteudo in canais.items():
            zf.writestr(f"{destino.stem}_{canal}_captura.bmp", conteudo)
    return destino


@pytest.fixture
def downloads(tmp_path, monkeypatch):
    """Aponta DOWNLOADS_DIR do server para uma pasta temporária."""
    raiz = tmp_path / "downloads"
    raiz.mkdir()
    monkeypatch.setattr(server, "DOWNLOADS_DIR", raiz)
    return raiz


# ─── CLASSIFICAÇÃO DE CANAL ───────────────────────────────────────────────────

def test_classificar_canal_reconhece_convencoes():
    assert classificar_canal("AUS_ICAO_Ak_Err_12_1_Uv_captura.bmp") == "Uv"
    assert classificar_canal("algo_wh.bmp") == "Wh"
    assert classificar_canal("Ir_algo.bmp") == "Ir"
    assert classificar_canal("AUS_ICAO_Ak_Err_12.bmp") is None


def test_classificar_canal_nao_confunde_sigla_de_pais():
    """'IRQ' contém 'ir' e 'TUV' contém 'uv' — não podem virar canal."""
    assert classificar_canal("IRQ_ICAO_Ak_Err_11_1.bmp") is None
    assert classificar_canal("TUV_ICAO_Ak_Err_11_1.bmp") is None


# ─── PAREAMENTO ───────────────────────────────────────────────────────────────

def test_extrai_tres_canais_do_mesmo_zip(downloads, tmp_path):
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Ak_Err_12_111.zip",
        {"Wh": b"zipA-wh", "Uv": b"zipA-uv", "Ir": b"zipA-ir"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("AUS", work, tipo="ICAO", subtipo="Ak")

    assert r["zip"] == "AUS_ICAO_Ak_Err_12_111.zip"
    assert r["casou_tipo_subtipo"] is True
    for canal in ("Wh", "Uv", "Ir"):
        assert r[canal] is not None, f"canal {canal} não extraído"
        assert r[canal].read_bytes() == f"zipA-{canal.lower()}".encode()


def test_nunca_mistura_camadas_de_zips_diferentes(downloads, tmp_path):
    """
    REGRESSÃO: o primeiro ZIP (alfabeticamente) só tem Wh; o segundo tem os
    três. A lógica antiga pegava o Wh do primeiro e o Uv do segundo — camadas
    de documentos diferentes. Agora tem que vir tudo do ZIP completo.
    """
    _criar_zip(downloads / "AUS" / "AUS_ICAO_Ak_Err_12_000.zip", {"Wh": b"zip-incompleto-wh"})
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Ak_Err_12_999.zip",
        {"Wh": b"zip-completo-wh", "Uv": b"zip-completo-uv", "Ir": b"zip-completo-ir"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("AUS", work, tipo="ICAO", subtipo="Ak")

    assert r["zip"] == "AUS_ICAO_Ak_Err_12_999.zip"
    origens = {r[c].read_bytes().split(b"-")[1] for c in ("Wh", "Uv", "Ir")}
    assert origens == {b"completo"}, "camadas vieram de ZIPs diferentes"


def test_prioriza_zip_que_casa_tipo_subtipo(downloads, tmp_path):
    """
    Dois documentos do mesmo país. Pedindo tipo=ICAO/subtipo=Ak, tem que sair o
    ZIP daquele documento — não o primeiro do país (que era o comportamento
    antigo, ignorando tipo/subtipo).
    """
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Aa_Err_12_001.zip",
        {"Wh": b"outro-wh", "Uv": b"outro-uv", "Ir": b"outro-ir"},
    )
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Ak_Err_12_002.zip",
        {"Wh": b"certo-wh", "Uv": b"certo-uv", "Ir": b"certo-ir"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("AUS", work, tipo="ICAO", subtipo="Ak")

    assert r["zip"] == "AUS_ICAO_Ak_Err_12_002.zip"
    assert r["casou_tipo_subtipo"] is True
    assert r["Uv"].read_bytes() == b"certo-uv"


def test_sem_zip_completo_devolve_parcial_sinalizado(downloads, tmp_path):
    """
    Nenhum ZIP tem os três canais: devolve o melhor parcial (de um único ZIP) em
    vez de completar com pedaços de outro. O portão de qualidade reprova depois,
    com motivo explícito de camada ausente.
    """
    _criar_zip(downloads / "AUS" / "AUS_ICAO_Ak_Err_12_001.zip", {"Wh": b"a-wh"})
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Ak_Err_12_002.zip",
        {"Wh": b"b-wh", "Uv": b"b-uv"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("AUS", work, tipo="ICAO", subtipo="Ak")

    assert r["Ir"] is None, "não deveria inventar camada Ir"
    assert r["Wh"] is not None and r["Uv"] is not None
    origens = {r[c].read_bytes().split(b"-")[0] for c in ("Wh", "Uv")}
    assert origens == {b"b"}, "parcial misturou ZIPs diferentes"


def test_pais_sem_pasta_retorna_vazio(downloads, tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    r = server._extrair_canais_do_mesmo_zip("ZZZ", work, tipo="ICAO", subtipo="Ak")
    assert r == {"Wh": None, "Uv": None, "Ir": None, "zip": None, "casou_tipo_subtipo": False}


def test_zip_corrompido_nao_derruba_busca(downloads, tmp_path):
    """Um ZIP inválido no meio do caminho não pode impedir achar o bom."""
    ruim = downloads / "AUS" / "AUS_ICAO_Ak_Err_12_000.zip"
    ruim.parent.mkdir(parents=True, exist_ok=True)
    ruim.write_bytes(b"nao sou um zip")
    _criar_zip(
        downloads / "AUS" / "AUS_ICAO_Ak_Err_12_001.zip",
        {"Wh": b"ok-wh", "Uv": b"ok-uv", "Ir": b"ok-ir"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("AUS", work, tipo="ICAO", subtipo="Ak")

    assert r["zip"] == "AUS_ICAO_Ak_Err_12_001.zip"
    assert r["Uv"].read_bytes() == b"ok-uv"


def test_funciona_sem_tipo_subtipo(downloads, tmp_path):
    """Chamada sem tipo/subtipo ainda deve achar um ZIP completo do país."""
    _criar_zip(
        downloads / "BRA" / "BRA_ICAO_Ak_Err_11_001.zip",
        {"Wh": b"x-wh", "Uv": b"x-uv", "Ir": b"x-ir"},
    )
    work = tmp_path / "work"
    work.mkdir()

    r = server._extrair_canais_do_mesmo_zip("BRA", work)

    assert r["zip"] == "BRA_ICAO_Ak_Err_11_001.zip"
    assert r["casou_tipo_subtipo"] is False
    assert all(r[c] is not None for c in ("Wh", "Uv", "Ir"))
