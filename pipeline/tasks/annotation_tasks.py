"""
Tasks de anotação: gera rascunhos de PSD (BASE + UV + IR + máscara de marcas
d'água pré-gerada via OpenCV) para agilizar o trabalho manual no GIMP.

O dev recebe um `.psd` já montado com as camadas de referência e uma camada
`0_FIBRAS_UV_OK` com um rascunho automático das marcas visíveis sob UV,
precisando apenas "dar uma polida" em vez de desenhar do zero.

Fluxo:
    ZIP gerado pelo dashboard (`_criar_zip_jira`, canais Wh/Uv/Ir por grupo)
    -> processar_zip_para_rascunhos()
       -> por grupo: gerar_rascunho_psd()
          -> gerar_mascara_uv_draft()  (OpenCV)
          -> _run_gimp_batch()         (GIMP 3 Script-Fu batch)
"""
from __future__ import annotations

import io
import logging
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Dict, Optional, Union

import cv2
import numpy as np

_log = logging.getLogger(__name__)

from pipeline.config import GIMP_EXE, QUALIDADE_BLOQUEAR
from pipeline.tasks.qualidade_camadas import ResultadoQualidade, avaliar_camadas


class QualidadeInsuficienteError(RuntimeError):
    """
    Levantada quando o portão de qualidade reprova as camadas antes de montar
    o PSD (ver pipeline/tasks/qualidade_camadas.py). Carrega o resultado
    completo para que quem chamou possa registrar os motivos no card do Jira /
    na lista de descartados, em vez de só logar uma mensagem genérica.
    """

    def __init__(self, nome_grupo: str, resultado: ResultadoQualidade):
        self.nome_grupo = nome_grupo
        self.resultado = resultado
        super().__init__(
            f"qualidade insuficiente em '{nome_grupo}': {'; '.join(resultado.problemas)}"
        )

# ─── MÁSCARA DE RASCUNHO (OpenCV) ────────────────────────────────────────────

def gerar_mascara_uv_draft(uv_path: Path, out_path: Path) -> Path:
    """
    Gera um rascunho de máscara de marcas UV a partir da imagem do canal UV.

    Usa threshold de Otsu sobre a imagem em escala de cinza para isolar as
    regiões que fluorescem sob luz UV, com uma abertura morfológica leve para
    remover ruído pontual. Resultado: fundo preto com marcas em branco,
    seguindo a convenção da camada `0_FIBRAS_UV_OK` (preta quando não há
    fibras visíveis).
    """
    img = cv2.imread(str(uv_path), cv2.IMREAD_GRAYSCALE)
    if img is None:
        raise ValueError(f"Não foi possível ler a imagem UV: {uv_path}")

    blur = cv2.GaussianBlur(img, (5, 5), 0)
    _, mask = cv2.threshold(blur, 0, 255, cv2.THRESH_BINARY + cv2.THRESH_OTSU)
    kernel = np.ones((3, 3), np.uint8)
    mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, kernel, iterations=1)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    cv2.imwrite(str(out_path), mask)
    return out_path


# ─── MONTAGEM DO PSD (GIMP 3 Script-Fu batch) ────────────────────────────────

def _scm_path(p: Path) -> str:
    """Formata um caminho para uso seguro dentro de uma string Script-Fu."""
    return p.resolve().as_posix().replace('"', '\\"')


def _build_psd_script(base_path: Path, layers: list[tuple[Path, str]], out_path: Path) -> str:
    """
    Monta o código Script-Fu (GIMP 3, API validada manualmente) que carrega
    `base_path` como camada BASE_WH e insere cada `(path, nome)` de `layers`
    por cima, salvando o resultado como PSD multi-camada em `out_path`.
    """
    base_str = _scm_path(base_path)
    lines = [
        f'(define image (car (gimp-file-load RUN-NONINTERACTIVE'
        f' "{base_str}" "{base_path.name}")))',
        "(define base-layer (vector-ref (car (gimp-image-get-layers image)) 0))",
        '(gimp-item-set-name base-layer "BASE_WH")',
    ]
    for i, (path, nome) in enumerate(layers):
        var = f"layer{i}"
        path_str = _scm_path(path)
        lines.append(
            f'(define {var} (car (gimp-file-load-layer RUN-NONINTERACTIVE'
            f' image "{path_str}")))'
        )
        lines.append(f"(gimp-image-insert-layer image {var} 0 -1)")
        lines.append(f'(gimp-item-set-name {var} "{nome}")')
    lines.append(
        f'(gimp-file-save RUN-NONINTERACTIVE image "{_scm_path(out_path)}" "{out_path.name}")'
    )
    lines.append("(gimp-image-delete image)")
    return "\n".join(lines)


def _run_gimp_batch(scm_path: Path, timeout: int = 180) -> tuple[bool, str]:
    """
    Executa `scm_path` via `gimp-console` em modo batch (`plug-in-script-fu-eval`).

    stdin é explicitamente redirecionado para DEVNULL: se um comando falhar,
    o console Script-Fu do GIMP pode cair num prompt interativo — sem isso,
    ele herdaria o stdin do processo pai e travaria o subprocess.
    """
    load_expr = f'(load "{scm_path.as_posix()}")'
    cmd = [
        str(GIMP_EXE),
        "-i",
        "--batch-interpreter=plug-in-script-fu-eval",
        "-b", load_expr,
        "-b", "(gimp-quit 0)",
    ]
    creationflags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            creationflags=creationflags,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        return False, f"timeout após {timeout}s: {exc}"
    except FileNotFoundError:
        return False, f"executável do GIMP não encontrado: {GIMP_EXE}"

    stderr = proc.stderr.decode("utf-8", errors="replace")
    return proc.returncode == 0, stderr


def gerar_rascunho_psd(
    nome_grupo: str,
    wh_path: Path,
    uv_path: Path,
    ir_path: Optional[Path],
    out_dir: Path,
    tmp_dir: Optional[Path] = None,
    gimp_timeout: int = 180,
) -> Path:
    """
    Monta um PSD de rascunho para um grupo (país/tipo/subtipo), com camadas:
      - BASE_WH: imagem normal (branca)
      - REF_UV: imagem de referência do canal UV
      - REF_IR: imagem de referência do canal IR (se disponível)
      - 0_FIBRAS_UV_OK: rascunho da máscara de marcas, gerado via OpenCV

    O dev finaliza manualmente no GIMP (ajusta a camada de marcas, renomeia
    para a convenção final de arquivo/camadas antes de enviar ao Jira).

    Antes de montar o PSD, as camadas passam pelo portão de qualidade
    (`qualidade_camadas.avaliar_camadas`): as três camadas (Wh/Uv/Ir) precisam
    existir, ser legíveis, ter as mesmas dimensões, não estar estouradas e
    produzir uma máscara de marcas não-degenerada. Reprovado → levanta
    `QualidadeInsuficienteError` sem gerar PSD (a menos que
    AKP_QUALIDADE_BLOQUEAR=false, modo observação).

    Retorna o caminho do PSD gerado. O resultado da avaliação de qualidade fica
    acessível em `gerar_rascunho_psd.ultima_qualidade` para quem precisar
    anexar as métricas/avisos ao card do Jira.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    work_dir = Path(tmp_dir) if tmp_dir else out_dir

    # A máscara é gerada ANTES da avaliação de propósito: a fração de área que
    # ela cobre é justamente um dos sinais de qualidade mais úteis (máscara
    # gigante = UV sem informação aproveitável).
    mask_path = work_dir / f"{nome_grupo}_mascara_draft.png"
    gerar_mascara_uv_draft(uv_path, mask_path)

    qualidade = avaliar_camadas(
        {"Wh": wh_path, "Uv": uv_path, "Ir": ir_path},
        mascara_path=mask_path,
    )
    gerar_rascunho_psd.ultima_qualidade = qualidade

    if not qualidade.aprovado:
        if QUALIDADE_BLOQUEAR:
            raise QualidadeInsuficienteError(nome_grupo, qualidade)
        _log.warning(
            "[ANOTACAO] %s — qualidade reprovada, mas AKP_QUALIDADE_BLOQUEAR=false; "
            "gerando rascunho mesmo assim: %s",
            nome_grupo, qualidade.resumo(),
        )
    elif qualidade.avisos:
        _log.info("[ANOTACAO] %s — %s", nome_grupo, qualidade.resumo())

    layers: list[tuple[Path, str]] = [(uv_path, "REF_UV")]
    if ir_path:
        layers.append((ir_path, "REF_IR"))
    layers.append((mask_path, "0_FIBRAS_UV_OK"))

    out_psd = out_dir / f"{nome_grupo}_rascunho.psd"
    scm_code = _build_psd_script(wh_path, layers, out_psd)
    scm_path = work_dir / f"{nome_grupo}_build.scm"
    scm_path.write_text(scm_code, encoding="utf-8")

    ok, log = _run_gimp_batch(scm_path, timeout=gimp_timeout)
    if not out_psd.exists():
        raise RuntimeError(f"Falha ao gerar PSD para '{nome_grupo}' (ok={ok}): {log}")
    return out_psd


# ─── ORQUESTRAÇÃO A PARTIR DO ZIP DO DASHBOARD ───────────────────────────────

def processar_zip_para_rascunhos(
    zip_bytes: bytes,
    out_dir: Path,
    tmp_dir: Optional[Path] = None,
    gimp_timeout: int = 180,
) -> Dict[str, Union[Path, str]]:
    """
    Recebe os bytes do ZIP gerado por `_criar_zip_jira` (dashboard) — estrutura
    `{grupo}/{canal}_{arquivo}` com canal em Wh/Uv/Ir — e monta um PSD de
    rascunho por grupo.

    Retorna um dict `{grupo: Path}` para sucessos e `{grupo: "erro: ..."}`
    para falhas (grupo sem alguma das três camadas obrigatórias, reprovado no
    portão de qualidade, ou erro no GIMP).

    As TRÊS camadas (Wh/Uv/Ir) são obrigatórias — antes o Ir era opcional, o
    que permitia entregar ao dev um PSD sem a referência de infravermelho.
    """
    work_dir = Path(tmp_dir) if tmp_dir else Path(tempfile.mkdtemp(prefix="akp_anotacao_"))
    work_dir.mkdir(parents=True, exist_ok=True)

    grupos: Dict[str, Dict[str, Path]] = {}
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            partes = Path(name).parts
            if len(partes) < 2:
                continue
            grupo, arquivo = partes[0], partes[-1]
            canal = next((c for c in ("Wh", "Uv", "Ir") if arquivo.startswith(f"{c}_")), None)
            if not canal:
                continue
            destino = work_dir / grupo / arquivo
            destino.parent.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(zf.read(name))
            grupos.setdefault(grupo, {})[canal] = destino

    resultados: Dict[str, Union[Path, str]] = {}
    for grupo, canais in grupos.items():
        faltando = [c for c in ("Wh", "Uv", "Ir") if c not in canais]
        if faltando:
            resultados[grupo] = (
                f"erro: faltam camadas obrigatórias {faltando} "
                "(as três — Wh, Uv e Ir — são exigidas)"
            )
            continue
        try:
            resultados[grupo] = gerar_rascunho_psd(
                nome_grupo=grupo,
                wh_path=canais["Wh"],
                uv_path=canais["Uv"],
                ir_path=canais["Ir"],
                out_dir=out_dir,
                tmp_dir=work_dir,
                gimp_timeout=gimp_timeout,
            )
        except QualidadeInsuficienteError as exc:
            # Reprovado no portão de qualidade — distinguido dos erros técnicos
            # porque a ação é diferente: não é pra tentar de novo, é pra
            # recapturar o documento (ou descartá-lo).
            resultados[grupo] = f"erro: qualidade insuficiente — {'; '.join(exc.resultado.problemas)}"
        except Exception as exc:
            resultados[grupo] = f"erro: {exc}"

    return resultados
