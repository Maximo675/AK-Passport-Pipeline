"""
Portão de qualidade das camadas (Wh / Uv / Ir) antes de gerar rascunho de PSD.

POR QUE EXISTE
--------------
Até 2026-07 o pipeline só verificava se as camadas EXISTIAM — e olhava apenas o
NOME do arquivo dentro do ZIP (`validation_tasks._verificar_zip`). Nunca abria a
imagem. Resultado: documentos ilegíveis chegavam até a pasta de anotação e só
eram descobertos quando alguém abria o PSD no GIMP e via que estava impossível
de anotar (ex: `AUS_ICAO_Ak_Err_12_...`, onde a camada visível era um borrão
preto/branco e o WH não correspondia ao UV).

O custo disso não é só o retrabalho: um card do Jira criado a partir de um
documento assim manda o dev que vai treinar o modelo (na Soraya) gastar tempo
num documento que nunca teve chance de dar certo.

O QUE ESTE MÓDULO CHECA
-----------------------
1. As TRÊS camadas obrigatórias estão presentes e são decodificáveis:
   Wh (luz branca), Uv (ultravioleta) e Ir (infravermelho). O IR passa a ser
   obrigatório aqui — antes era opcional na montagem do PSD.
2. As três têm as mesmas dimensões. Divergência de tamanho é o sinal mais
   confiável de que as camadas vieram de documentos/capturas DIFERENTES — o
   pareamento errado era um bug real (cada canal era buscado num ZIP
   independente), corrigido em `server._extrair_canais_do_mesmo_zip`. Esta
   checagem continua valendo como rede de segurança, inclusive para camadas
   que venham da curadoria manual.
3. Nenhuma camada está saturada/estourada (fração de pixels grudados em 0 ou
   255 acima do limite) nem chapada sem contraste (desvio padrão baixo).
4. A máscara de marcas gerada pelo Otsu não é degenerada. Este é o teste que
   pega exatamente o caso da captura ruim: numa imagem UV boa, as marcas que
   fluorescem são ESPARSAS, então a máscara sai com uma fração pequena de
   branco. Quando o UV está estourado ou sem informação, o Otsu não tem onde se
   agarrar e devolve um borrão gigante — é o "documento horrível" visto no GIMP.

SOBRE COMPARAR Wh COM Uv DIRETAMENTE
------------------------------------
Seria tentador exigir que Wh e Uv "se pareçam" (via hash perceptual) para
detectar pareamento errado. Não fazemos isso como reprovação automática de
propósito: Wh e Uv do MESMO documento são legitimamente muito diferentes entre
si — é justamente essa a razão de capturar sob UV (revelar o que não aparece na
luz branca). Um limite apertado aqui reprovaria documentos bons. Então o hash é
calculado e REPORTADO como métrica/aviso (útil pra auditoria e pra calibrar um
limite no futuro com dados reais), mas quem reprova é a divergência de
dimensões, que não tem essa ambiguidade.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import cv2
import numpy as np

from pipeline.config import (
    QUALIDADE_CONTRASTE_MIN,
    QUALIDADE_CONTRASTE_MIN_POR_CANAL,
    QUALIDADE_MASCARA_BLOQUEIA,
    QUALIDADE_MASCARA_FRACAO_MAX,
    QUALIDADE_SATURACAO_MAX,
)

_log = logging.getLogger(__name__)

CAMADAS_OBRIGATORIAS = ("Wh", "Uv", "Ir")


@dataclass
class MetricasCamada:
    """Métricas de uma única camada, para log/auditoria no card do Jira."""

    canal: str
    largura: int
    altura: int
    contraste: float          # desvio padrão dos tons de cinza (0-255)
    fracao_saturada: float    # fração de pixels grudados em 0 ou 255

    def resumo(self) -> str:
        return (
            f"{self.canal}: {self.largura}x{self.altura}, "
            f"contraste={self.contraste:.1f}, "
            f"saturação={self.fracao_saturada * 100:.1f}%"
        )


@dataclass
class ResultadoQualidade:
    """
    Veredito do portão de qualidade.

    `aprovado` False significa: NÃO gerar rascunho de PSD e NÃO mandar esse
    documento pro dev treinar — `problemas` explica o porquê, em linguagem
    que faz sentido dentro de um card do Jira.

    `avisos` são coisas suspeitas mas não eliminatórias — o documento passa,
    e o aviso vai junto pro card para quem for anotar decidir.
    """

    aprovado: bool
    problemas: List[str] = field(default_factory=list)
    avisos: List[str] = field(default_factory=list)
    metricas: Dict[str, MetricasCamada] = field(default_factory=dict)
    fracao_mascara: Optional[float] = None

    def resumo(self) -> str:
        """Texto de uma linha para log."""
        if self.aprovado:
            base = "APROVADO"
        else:
            base = f"REPROVADO ({'; '.join(self.problemas)})"
        if self.avisos:
            base += f" | avisos: {'; '.join(self.avisos)}"
        return base


def _medir_camada(canal: str, path: Path) -> Optional[MetricasCamada]:
    """
    Lê a imagem em tons de cinza e extrai as métricas. Retorna None se a
    imagem não puder ser decodificada (arquivo corrompido, formato
    inesperado, caminho inexistente).
    """
    img = cv2.imread(str(path), cv2.IMREAD_GRAYSCALE)
    if img is None or img.size == 0:
        return None

    altura, largura = img.shape[:2]
    saturados = int(np.count_nonzero((img == 0) | (img == 255)))
    return MetricasCamada(
        canal=canal,
        largura=int(largura),
        altura=int(altura),
        contraste=float(img.std()),
        fracao_saturada=saturados / float(img.size),
    )


def _hash_perceptual_arquivo(path: Path, tamanho: int = 8) -> Optional[int]:
    """
    Average hash (aHash) da imagem — mesma ideia de `db_tasks._hash_perceptual`,
    mas lendo direto do disco via OpenCV (aqui já temos cv2 carregado; evita
    reabrir com PIL só pra isso).
    """
    img = cv2.imread(str(path), cv2.IMREAD_GRAYSCALE)
    if img is None or img.size == 0:
        return None
    pequeno = cv2.resize(img, (tamanho, tamanho), interpolation=cv2.INTER_AREA)
    media = pequeno.mean()
    bits = 0
    for valor in pequeno.flatten():
        bits = (bits << 1) | (1 if valor >= media else 0)
    return bits


def _distancia_hamming(a: int, b: int) -> int:
    return bin(a ^ b).count("1")


def avaliar_camadas(
    caminhos: Dict[str, Optional[Path]],
    mascara_path: Optional[Path] = None,
) -> ResultadoQualidade:
    """
    Avalia um conjunto de camadas antes de montar o rascunho de PSD.

    Args:
        caminhos: dict canal → caminho, ex: {"Wh": ..., "Uv": ..., "Ir": ...}.
                  Canal ausente ou None é tratado como camada faltando.
        mascara_path: caminho da máscara de marcas já gerada (Otsu), se
                  disponível. Quando fornecida, entra a checagem de máscara
                  degenerada — a que pega o caso clássico de UV estourado.

    Returns:
        ResultadoQualidade com veredito, problemas, avisos e métricas.
    """
    problemas: List[str] = []
    avisos: List[str] = []
    metricas: Dict[str, MetricasCamada] = {}

    # ── 1. Presença e legibilidade das três camadas obrigatórias ──────────
    for canal in CAMADAS_OBRIGATORIAS:
        path = caminhos.get(canal)
        if path is None:
            problemas.append(f"camada {canal} ausente")
            continue
        path = Path(path)
        if not path.is_file():
            problemas.append(f"camada {canal} não encontrada no disco ({path.name})")
            continue
        m = _medir_camada(canal, path)
        if m is None:
            problemas.append(f"camada {canal} ilegível/corrompida ({path.name})")
            continue
        metricas[canal] = m

    # ── 2. Dimensões iguais entre as camadas que deram pra ler ────────────
    # Sinal mais confiável de pareamento errado (camadas de documentos
    # diferentes coladas juntas).
    dimensoes = {(m.largura, m.altura) for m in metricas.values()}
    if len(dimensoes) > 1:
        detalhe = ", ".join(f"{m.canal}={m.largura}x{m.altura}" for m in metricas.values())
        problemas.append(
            f"camadas com dimensões divergentes ({detalhe}) — provável pareamento "
            "de capturas de documentos diferentes"
        )

    # ── 3. Contraste e saturação por camada ───────────────────────────────
    # Limite de contraste é POR CANAL: o UV legitimamente tem uma ordem de
    # magnitude menos contraste que Wh/Ir (ver comentário em config.py).
    for m in metricas.values():
        limite_contraste = QUALIDADE_CONTRASTE_MIN_POR_CANAL.get(
            m.canal, QUALIDADE_CONTRASTE_MIN
        )
        if m.contraste < limite_contraste:
            problemas.append(
                f"camada {m.canal} sem contraste (desvio padrão {m.contraste:.1f} < "
                f"{limite_contraste}) — imagem chapada/quase uniforme"
            )
        if m.fracao_saturada > QUALIDADE_SATURACAO_MAX:
            problemas.append(
                f"camada {m.canal} estourada ({m.fracao_saturada * 100:.0f}% dos pixels "
                f"saturados, limite {QUALIDADE_SATURACAO_MAX * 100:.0f}%)"
            )

    # ── 4. Máscara de marcas degenerada ───────────────────────────────────
    fracao_mascara: Optional[float] = None
    if mascara_path is not None and Path(mascara_path).is_file():
        mask = cv2.imread(str(mascara_path), cv2.IMREAD_GRAYSCALE)
        if mask is not None and mask.size > 0:
            fracao_mascara = float(np.count_nonzero(mask > 127)) / float(mask.size)
            if fracao_mascara > QUALIDADE_MASCARA_FRACAO_MAX:
                msg = (
                    f"máscara de marcas degenerada ({fracao_mascara * 100:.0f}% da imagem "
                    f"marcada, limite {QUALIDADE_MASCARA_FRACAO_MAX * 100:.0f}%) — as marcas "
                    "UV deveriam ser esparsas; um borrão desse tamanho sugere UV estourado "
                    "ou com marcas fracas demais para o Otsu separar"
                )
                # Aviso por padrão, não reprovação: sem documentos rotulados à
                # mão não sabemos se esse grupo é realmente inaproveitável, e
                # reprovar documento bom é o erro mais caro (ver config.py).
                if QUALIDADE_MASCARA_BLOQUEIA:
                    problemas.append(msg)
                else:
                    avisos.append(msg + " [aviso — revisar na anotação]")
            elif fracao_mascara == 0.0:
                # Não reprova: a convenção da camada 0_FIBRAS_UV_OK é ser preta
                # quando não há fibras visíveis (ver annotation_tasks). Mas vale
                # avisar, porque também pode ser UV subexposto.
                avisos.append(
                    "máscara de marcas totalmente vazia — pode ser documento sem "
                    "fibras UV (normal) ou UV subexposto (revisar)"
                )

    # ── 5. Hash perceptual Wh↔Uv — aviso apenas (ver docstring do módulo) ──
    wh_path, uv_path = caminhos.get("Wh"), caminhos.get("Uv")
    if wh_path and uv_path and "Wh" in metricas and "Uv" in metricas:
        h_wh = _hash_perceptual_arquivo(Path(wh_path))
        h_uv = _hash_perceptual_arquivo(Path(uv_path))
        if h_wh is not None and h_uv is not None:
            dist = _distancia_hamming(h_wh, h_uv)
            # 64 bits no total (8x8). Distância muito alta = imagens sem nada
            # em comum estruturalmente. NÃO reprova (Wh e Uv do mesmo doc são
            # legitimamente diferentes), só registra pra auditoria/calibração.
            if dist >= 32:
                avisos.append(
                    f"Wh e Uv com estrutura muito distinta (distância perceptual "
                    f"{dist}/64) — conferir se são o mesmo documento"
                )

    return ResultadoQualidade(
        aprovado=not problemas,
        problemas=problemas,
        avisos=avisos,
        metricas=metricas,
        fracao_mascara=fracao_mascara,
    )
