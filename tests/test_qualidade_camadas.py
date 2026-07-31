"""
Testes do portão de qualidade das camadas (pipeline/tasks/qualidade_camadas.py)
e do detector de camadas por nome (validation_tasks.detectar_camadas_em_nomes).

Diferente dos smoke tests de PRADO/EdisonTD, estes NÃO dependem de rede nem de
site externo — geram imagens sintéticas com numpy/OpenCV em tmp_path. Rodam
rápido e podem entrar em qualquer suíte:

    .\\.venv\\Scripts\\python.exe -m pytest tests/test_qualidade_camadas.py -v

Os casos cobrem exatamente os cenários que motivaram o portão:
  - documento bom passa (não queremos um portão que reprova coisa boa);
  - camada faltando reprova (as três — Wh/Uv/Ir — são obrigatórias);
  - dimensões divergentes reprovam (sinal de pareamento de documentos
    diferentes, como no caso AUS_ICAO_Ak_Err_12 visto no GIMP);
  - imagem chapada/estourada reprova;
  - máscara degenerada (borrão gigante) reprova;
  - IRQ/TUV não passam por falso positivo de substring no nome.
"""
from __future__ import annotations

import numpy as np
import pytest

cv2 = pytest.importorskip("cv2", reason="OpenCV não instalado (pip install opencv-python)")

from pipeline.tasks.qualidade_camadas import avaliar_camadas
from pipeline.tasks.validation_tasks import detectar_camadas_em_nomes


# ─── HELPERS ──────────────────────────────────────────────────────────────────

def _salvar(path, img) -> str:
    cv2.imwrite(str(path), img)
    return str(path)


def _imagem_com_textura(largura=200, altura=120, semente=0):
    """Imagem com ruído/estrutura suficiente pra ter contraste real."""
    rng = np.random.default_rng(semente)
    return rng.integers(40, 215, size=(altura, largura), dtype=np.uint8)


def _imagem_chapada(largura=200, altura=120, valor=255):
    """Imagem uniforme — sem contraste nenhum (caso 'estourada')."""
    return np.full((altura, largura), valor, dtype=np.uint8)


def _mascara_esparsa(largura=200, altura=120):
    """Máscara com marcas esparsas — como deveria ser um UV bom."""
    mask = np.zeros((altura, largura), dtype=np.uint8)
    mask[10:16, 10:40] = 255      # ~1.5% da área
    return mask


def _mascara_degenerada(largura=200, altura=120):
    """Máscara cobrindo quase tudo — o 'borrão' de UV estourado."""
    mask = np.zeros((altura, largura), dtype=np.uint8)
    mask[: int(altura * 0.8), :] = 255
    return mask


def _trio_valido(tmp_path, semente_base=1):
    """Wh/Uv/Ir com mesmas dimensões e contraste — documento saudável."""
    return {
        "Wh": _salvar(tmp_path / "wh.bmp", _imagem_com_textura(semente=semente_base)),
        "Uv": _salvar(tmp_path / "uv.bmp", _imagem_com_textura(semente=semente_base + 1)),
        "Ir": _salvar(tmp_path / "ir.bmp", _imagem_com_textura(semente=semente_base + 2)),
    }


# ─── PORTÃO DE QUALIDADE ──────────────────────────────────────────────────────

def test_documento_bom_e_aprovado(tmp_path):
    """Guarda contra portão excessivamente rígido: bom tem que passar."""
    caminhos = _trio_valido(tmp_path)
    mascara = _salvar(tmp_path / "mask.png", _mascara_esparsa())

    r = avaliar_camadas(caminhos, mascara_path=mascara)

    assert r.aprovado, f"documento bom foi reprovado: {r.problemas}"
    assert set(r.metricas) == {"Wh", "Uv", "Ir"}


@pytest.mark.parametrize("canal_faltando", ["Wh", "Uv", "Ir"])
def test_camada_faltando_reprova(tmp_path, canal_faltando):
    """As TRÊS camadas são obrigatórias — inclusive Ir, que antes era opcional."""
    caminhos = _trio_valido(tmp_path)
    caminhos[canal_faltando] = None

    r = avaliar_camadas(caminhos, mascara_path=_salvar(tmp_path / "m.png", _mascara_esparsa()))

    assert not r.aprovado
    assert any(f"camada {canal_faltando} ausente" in p for p in r.problemas), r.problemas


def test_dimensoes_divergentes_reprovam(tmp_path):
    """
    Caso AUS_ICAO_Ak_Err_12: WH de um documento, UV de outro. O sinal
    detectável e sem ambiguidade é a diferença de dimensões.
    """
    caminhos = _trio_valido(tmp_path)
    caminhos["Uv"] = _salvar(
        tmp_path / "uv_outro.bmp", _imagem_com_textura(largura=640, altura=480, semente=9)
    )

    r = avaliar_camadas(caminhos, mascara_path=_salvar(tmp_path / "m.png", _mascara_esparsa()))

    assert not r.aprovado
    assert any("dimensões divergentes" in p for p in r.problemas), r.problemas


def test_camada_chapada_reprova(tmp_path):
    """Imagem uniforme (branco estourado) não dá pra anotar."""
    caminhos = _trio_valido(tmp_path)
    caminhos["Uv"] = _salvar(tmp_path / "uv_branco.bmp", _imagem_chapada(valor=255))

    r = avaliar_camadas(caminhos)

    assert not r.aprovado
    # Uniforme dispara os dois critérios (sem contraste e saturada) — basta um.
    assert any("Uv" in p for p in r.problemas), r.problemas


def test_mascara_degenerada_reprova(tmp_path):
    """
    O sintoma visto no GIMP: máscara cobrindo metade da página. Marcas UV reais
    são esparsas; borrão gigante = Otsu sem estrutura pra separar.
    """
    caminhos = _trio_valido(tmp_path)
    mascara = _salvar(tmp_path / "mask_ruim.png", _mascara_degenerada())

    r = avaliar_camadas(caminhos, mascara_path=mascara)

    assert not r.aprovado
    assert any("máscara de marcas degenerada" in p for p in r.problemas), r.problemas
    assert r.fracao_mascara is not None and r.fracao_mascara > 0.5


def test_mascara_vazia_avisa_mas_nao_reprova(tmp_path):
    """
    Máscara preta é a convenção pra 'sem fibras visíveis' (ver annotation_tasks)
    — pode ser legítimo. Vira aviso, não reprovação.
    """
    caminhos = _trio_valido(tmp_path)
    mascara = _salvar(tmp_path / "mask_vazia.png", np.zeros((120, 200), dtype=np.uint8))

    r = avaliar_camadas(caminhos, mascara_path=mascara)

    assert r.aprovado, r.problemas
    assert any("vazia" in a for a in r.avisos), r.avisos


def test_camada_ilegivel_reprova(tmp_path):
    """Arquivo que não é imagem decodificável."""
    ruim = tmp_path / "quebrado.bmp"
    ruim.write_bytes(b"isso nao e um bmp")
    caminhos = _trio_valido(tmp_path)
    caminhos["Ir"] = str(ruim)

    r = avaliar_camadas(caminhos)

    assert not r.aprovado
    assert any("ilegível" in p or "corrompida" in p for p in r.problemas), r.problemas


# ─── DETECTOR DE CAMADAS POR NOME (falso positivo de substring) ───────────────

def test_detecta_camadas_por_sufixo():
    nomes = [
        "AUS_ICAO_Ak_Err_12_123_wh.bmp",
        "AUS_ICAO_Ak_Err_12_123_uv.bmp",
        "AUS_ICAO_Ak_Err_12_123_ir.bmp",
    ]
    assert detectar_camadas_em_nomes(nomes) == {"Wh": True, "Uv": True, "Ir": True}


def test_iraque_sem_camada_ir_nao_passa_por_substring():
    """
    Regressão: 'IRQ' contém 'ir'. Com o substring solto antigo, um ZIP do
    Iraque SEM camada infravermelha era aprovado como se tivesse as três.
    """
    nomes = ["IRQ_ICAO_Ak_Err_11_1_wh.bmp", "IRQ_ICAO_Ak_Err_11_1_uv.bmp"]
    camadas = detectar_camadas_em_nomes(nomes)
    assert camadas["Ir"] is False, "falso positivo: 'ir' casou dentro de 'IRQ'"
    assert camadas["Wh"] is True and camadas["Uv"] is True


def test_tuvalu_sem_camada_uv_nao_passa_por_substring():
    """Mesma classe de bug: 'TUV' contém 'uv'."""
    nomes = ["TUV_ICAO_Ak_Err_11_1_wh.bmp", "TUV_ICAO_Ak_Err_11_1_ir.bmp"]
    camadas = detectar_camadas_em_nomes(nomes)
    assert camadas["Uv"] is False, "falso positivo: 'uv' casou dentro de 'TUV'"


def test_prefixo_de_canal_tambem_e_reconhecido():
    """Formato do ZIP montado pelo dashboard: 'Wh_arquivo.bmp'."""
    nomes = ["Wh_algo.bmp", "Uv_algo.bmp", "Ir_algo.bmp"]
    assert detectar_camadas_em_nomes(nomes) == {"Wh": True, "Uv": True, "Ir": True}


def test_ignora_arquivos_nao_bmp():
    nomes = ["leia-me_wh_uv_ir.txt", "AUS_wh.bmp", "AUS_uv.bmp", "AUS_ir.bmp"]
    assert detectar_camadas_em_nomes(nomes) == {"Wh": True, "Uv": True, "Ir": True}
    assert detectar_camadas_em_nomes(["leia-me_wh_uv_ir.txt"]) == {
        "Wh": False, "Uv": False, "Ir": False,
    }
