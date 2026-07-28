"""
Dashboard de QA — AK Passport Pipeline
Streamlit app para revisão visual de passaportes por país.

Executar:
    streamlit run dashboard/app.py
"""
from __future__ import annotations

import io
import json
import sqlite3
import zipfile
from pathlib import Path

import pandas as pd
import streamlit as st

# ─── CONFIGURAÇÃO DA PÁGINA ───────────────────────────────────────────────────

st.set_page_config(
    page_title="AK Passport QA",
    page_icon="🛂",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── CSS GLOBAL ───────────────────────────────────────────────────────────────

st.markdown("""
<style>
/* ── Layout base ── */
.main .block-container { padding-top: 1.5rem; max-width: 1440px; }
header[data-testid="stHeader"] { background: transparent; }
.stApp { background: #f8fafc; }

/* ── Sidebar dark ── */
[data-testid="stSidebar"] {
    background: linear-gradient(180deg, #0f172a 0%, #1e293b 100%) !important;
    border-right: 1px solid #1e293b;
}
[data-testid="stSidebar"] label,
[data-testid="stSidebar"] p,
[data-testid="stSidebar"] span,
[data-testid="stSidebar"] div { color: #cbd5e1 !important; }
[data-testid="stSidebar"] .stTextInput input {
    background: #1e293b !important;
    border: 1px solid #475569 !important;
    color: #f1f5f9 !important;
    border-radius: 8px !important;
}
[data-testid="stSidebar"] .stTextInput input:focus {
    border-color: #6366f1 !important;
    box-shadow: 0 0 0 3px rgba(99,102,241,.2) !important;
}
[data-testid="stSidebar"] .stRadio > div { gap: 4px; }
[data-testid="stSidebar"] .stRadio > label { font-weight: 600; font-size: .85rem; }
[data-testid="stSidebar"] .stRadio div[role="radiogroup"] label {
    background: rgba(255,255,255,.04);
    border: 1px solid #334155;
    border-radius: 8px;
    padding: 9px 14px !important;
    width: 100%;
    transition: all .15s;
    cursor: pointer;
}
[data-testid="stSidebar"] .stRadio div[role="radiogroup"] label:hover {
    background: rgba(99,102,241,.15) !important;
    border-color: #6366f1 !important;
}
[data-testid="stSidebar"] hr { border-color: #334155 !important; }

/* ── Metric cards ── */
.ak-metric {
    background: #fff;
    border-radius: 14px;
    padding: 20px 22px;
    border-left: 4px solid #6366f1;
    box-shadow: 0 1px 3px rgba(0,0,0,.06), 0 4px 12px rgba(0,0,0,.04);
    height: 100%;
    transition: transform .15s, box-shadow .15s;
}
.ak-metric:hover { transform: translateY(-2px); box-shadow: 0 4px 16px rgba(0,0,0,.1); }
.ak-metric.green  { border-left-color: #10b981; }
.ak-metric.amber  { border-left-color: #f59e0b; }
.ak-metric.red    { border-left-color: #ef4444; }
.ak-metric.blue   { border-left-color: #3b82f6; }
.ak-metric.purple { border-left-color: #8b5cf6; }
.ak-metric.indigo { border-left-color: #6366f1; }
.ak-metric-icon { font-size: 1.4rem; margin-bottom: 6px; }
.ak-metric-val  { font-size: 2rem; font-weight: 800; color: #0f172a; line-height: 1.1; }
.ak-metric-lbl  { font-size: .76rem; color: #64748b; text-transform: uppercase;
                   letter-spacing: .07em; margin-top: 5px; font-weight: 600; }
.ak-metric-delta { font-size: .8rem; margin-top: 6px; font-weight: 600; }
.ak-metric-delta.pos { color: #10b981; }
.ak-metric-delta.neg { color: #ef4444; }
.ak-metric-delta.neu { color: #6366f1; }

/* ── Page header banner ── */
.ak-page-header {
    background: linear-gradient(135deg, #6366f1 0%, #8b5cf6 60%, #a855f7 100%);
    border-radius: 16px;
    padding: 26px 32px;
    margin-bottom: 28px;
    color: white;
    box-shadow: 0 4px 20px rgba(99,102,241,.3);
}
.ak-page-header h1 { color: white !important; font-size: 1.65rem; margin: 0;
                      font-weight: 800; letter-spacing: -.02em; }
.ak-page-header p  { color: rgba(255,255,255,.75); margin: 8px 0 0; font-size: .9rem; }

/* ── Section dividers ── */
.ak-section {
    font-size: 1rem; font-weight: 700; color: #1e293b;
    border-left: 3px solid #6366f1; padding-left: 12px;
    margin: 28px 0 14px;
}

/* ── Cards container ── */
.ak-card {
    background: #fff; border-radius: 14px;
    border: 1px solid #e2e8f0;
    padding: 22px 26px; margin-bottom: 16px;
    box-shadow: 0 1px 3px rgba(0,0,0,.05);
}

/* ── Status badges ── */
.badge { display:inline-flex; align-items:center; gap:5px; padding:3px 11px;
         border-radius:20px; font-size:.73rem; font-weight:700; }
.badge::before { content:"●"; font-size:.55rem; }
.badge-active   { background:#d1fae5; color:#065f46; }
.badge-unusable { background:#fee2e2; color:#991b1b; }
.badge-review   { background:#fef3c7; color:#92400e; }
.badge-new      { background:#ede9fe; color:#5b21b6; }

/* ── Buttons ── */
div[data-testid="stButton"] button {
    border-radius: 9px !important; font-weight: 600 !important;
    transition: all .15s !important;
}
div[data-testid="stDownloadButton"] button {
    background: linear-gradient(135deg, #6366f1, #8b5cf6) !important;
    color: white !important; border: none !important;
    border-radius: 9px !important; font-weight: 600 !important;
    box-shadow: 0 2px 8px rgba(99,102,241,.35) !important;
}
div[data-testid="stDownloadButton"] button:hover {
    box-shadow: 0 4px 16px rgba(99,102,241,.5) !important;
    transform: translateY(-1px) !important;
}

/* ── DataFrames ── */
[data-testid="stDataFrame"] > div {
    border-radius: 12px !important;
    border: 1px solid #e2e8f0 !important;
    overflow: hidden;
}

/* ── Alerts / info boxes ── */
[data-testid="stAlert"] { border-radius: 10px !important; }
div[data-testid="stAlert"] > div { border-radius: 10px !important; }

/* ── Select / Slider ── */
[data-testid="stSelectbox"] > div > div,
[data-testid="stSlider"] { border-radius: 8px !important; }

/* ── Metrics nativas (fallback) ── */
[data-testid="stMetric"] {
    background: #fff; border-radius: 12px;
    border: 1px solid #e2e8f0;
    padding: 16px 20px !important;
    box-shadow: 0 1px 3px rgba(0,0,0,.05);
}
</style>
""", unsafe_allow_html=True)


# ─── HELPERS VISUAIS ─────────────────────────────────────────────────────────

def _metric_card(label: str, value, color: str = "indigo",
                 icon: str = "", delta: str = "", delta_pos: bool = True) -> str:
    delta_html = ""
    if delta:
        cls = "pos" if delta_pos else "neg"
        arrow = "▲" if delta_pos else "▼"
        delta_html = f'<div class="ak-metric-delta {cls}">{arrow} {delta}</div>'
    icon_html = f'<div class="ak-metric-icon">{icon}</div>' if icon else ""
    return (
        f'<div class="ak-metric {color}">'
        f'  {icon_html}'
        f'  <div class="ak-metric-val">{value}</div>'
        f'  <div class="ak-metric-lbl">{label}</div>'
        f'  {delta_html}'
        f'</div>'
    )


def _page_header(title: str, subtitle: str = "") -> None:
    sub = f"<p>{subtitle}</p>" if subtitle else ""
    st.markdown(f'<div class="ak-page-header"><h1>{title}</h1>{sub}</div>',
                unsafe_allow_html=True)


def _section(title: str) -> None:
    st.markdown(f'<div class="ak-section">{title}</div>', unsafe_allow_html=True)

# ─── HELPERS ─────────────────────────────────────────────────────────────────

def _get_db_path() -> Path | None:
    import os
    default = Path(os.environ.get("USERPROFILE", Path.home())) / "akpassfilter" / "passports.db"
    return default if default.exists() else None


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn


def _carregar_documentos(db_path: Path) -> pd.DataFrame:
    conn = _connect(db_path)
    df = pd.read_sql_query(
        "SELECT id, country, type, subtype, model AS ano, status FROM DOCUMENT_ID ORDER BY country, subtype",
        conn,
    )
    conn.close()
    return df


def _atualizar_status(db_path: Path, doc_id: int, novo_status: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE DOCUMENT_ID SET status=? WHERE id=?", [novo_status, doc_id])
    conn.commit()
    conn.close()


def _marcar_sem_data(db_path: Path) -> int:
    conn = sqlite3.connect(db_path)
    cur = conn.execute(
        "UPDATE DOCUMENT_ID SET status='unusable' WHERE model='ND' AND status='active'"
    )
    count = cur.rowcount
    conn.commit()
    conn.close()
    return count


def _listar_imgs_uv(downloads_dir: Path, pais: str) -> list[Path]:
    """Lista BMPs UV em qualquer subdiretório _uv_preview dentro da pasta do país."""
    pasta_pais = downloads_dir / pais
    if not pasta_pais.exists():
        return []
    imgs: list[Path] = []
    for preview_dir in pasta_pais.rglob("_uv_preview"):
        if preview_dir.is_dir():
            imgs.extend(preview_dir.rglob("*.bmp"))
    return sorted(set(imgs))


@st.cache_data(ttl=300)
def _criar_zip_jira(downloads_dir_str: str, pais: str) -> bytes | None:
    """
    Cria um ZIP em memória com uma amostra representativa por (country, type, subtype).
    Inclui os canais: Wh (normal), Uv, Ir — extraídos diretamente dos ZIPs fonte.
    """
    pasta_pais = Path(downloads_dir_str) / pais
    if not pasta_pais.exists():
        return None

    source_zips = sorted(pasta_pais.rglob("*.zip"))
    if not source_zips:
        return None

    # Uma amostra por grupo (country_type_subtype)
    grupos: dict[str, Path] = {}
    for z in source_zips:
        tokens = z.stem.split("_")
        if len(tokens) >= 3:
            chave = "_".join(tokens[:3])  # ex: ARG_ICAO_Ak
            if chave not in grupos:
                grupos[chave] = z

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as out:
        for grupo, zip_path in grupos.items():
            try:
                with zipfile.ZipFile(zip_path) as inner:
                    for name in inner.namelist():
                        bname = Path(name).name
                        canal: str | None = None
                        for c in ("Wh", "Uv", "Ir"):
                            if f"_{c}_" in bname and bname.lower().endswith(".bmp"):
                                canal = c
                                break
                        if canal:
                            dest = f"{grupo}/{canal}_{bname}"
                            out.writestr(dest, inner.read(name))
            except Exception:
                pass

    data = buf.getvalue()
    return data if data else None


def _carregar_relatorio(reports_dir: Path) -> dict:
    p = reports_dir / "contagem_erros_icao_no_icao.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return {}


def _carregar_documentos_novos(reports_dir: Path) -> list[dict]:
    """Lê documentos_novos.json gerado pelo pipeline (docs não treinados)."""
    p = reports_dir / "documentos_novos.json"
    if p and p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return []
    return []


# ─── SIDEBAR ─────────────────────────────────────────────────────────────────

with st.sidebar:
    st.markdown("""
    <div style="text-align:center; padding:20px 0 16px;">
        <div style="font-size:2.8rem; line-height:1">🛂</div>
        <div style="font-size:1.15rem; font-weight:800; color:#f1f5f9; margin-top:8px;
                    letter-spacing:-.01em">AK Passport QA</div>
        <div style="font-size:.75rem; color:#475569; margin-top:3px;
                    text-transform:uppercase; letter-spacing:.08em">Pipeline Dashboard</div>
    </div>
    """, unsafe_allow_html=True)

    st.markdown('<hr style="margin:0 0 16px"/>', unsafe_allow_html=True)
    st.markdown('<div style="font-size:.75rem; color:#475569; text-transform:uppercase; letter-spacing:.07em; font-weight:700; margin-bottom:8px">⚙️ Configuração</div>', unsafe_allow_html=True)

    db_input = st.text_input(
        "Banco de dados (.db)",
        value=str(_get_db_path() or ""),
        help="Caminho absoluto para o passports.db",
    )
    db_path = Path(db_input) if db_input else None

    downloads_input = st.text_input(
        "Pasta de downloads",
        value=str(
            Path(db_path).parent / "downloads"
            if db_path else ""
        ),
    )
    downloads_dir = Path(downloads_input) if downloads_input else None

    reports_input = st.text_input(
        "Pasta de relatórios",
        value=str(
            Path(db_path).parent / "reports"
            if db_path else ""
        ),
    )
    reports_dir = Path(reports_input) if reports_input else None

    st.markdown('<hr style="margin:16px 0"/>', unsafe_allow_html=True)
    st.markdown('<div style="font-size:.75rem; color:#475569; text-transform:uppercase; letter-spacing:.07em; font-weight:700; margin-bottom:8px">🧭 Navegação</div>', unsafe_allow_html=True)

    aba = st.radio(
        "",
        ["📊 Visão Geral", "🗂️ Documentos", "🖼️ Galeria UV", "📈 Relatório de Erros"],
        label_visibility="collapsed",
    )

    st.markdown('<hr style="margin:16px 0"/>', unsafe_allow_html=True)
    st.markdown(
        '<div style="font-size:.72rem; color:#334155; text-align:center; padding-bottom:8px">'
        'AK Passport Pipeline v1.0</div>',
        unsafe_allow_html=True,
    )

# ─── VALIDAÇÃO DE PATHS ───────────────────────────────────────────────────────

if not db_path or not db_path.exists():
    st.markdown("""
    <div style="text-align:center; padding:80px 20px;">
        <div style="font-size:3.5rem">🛂</div>
        <h2 style="color:#1e293b; margin-top:16px">AK Passport QA Dashboard</h2>
        <p style="color:#64748b; font-size:1rem; max-width:420px; margin:12px auto">
            Configure o caminho do banco de dados <code>passports.db</code>
            na barra lateral para começar.
        </p>
    </div>
    """, unsafe_allow_html=True)
    st.stop()

# ─── ABA: VISÃO GERAL ─────────────────────────────────────────────────────────

if aba == "📊 Visão Geral":
    _page_header(
        "📊 Visão Geral",
        "Resumo consolidado do banco de dados e status do pipeline.",
    )

    df = _carregar_documentos(db_path)
    docs_novos_vg = _carregar_documentos_novos(reports_dir) if reports_dir else []

    n_total   = len(df)
    n_paises  = df["country"].nunique()
    n_nd      = int((df["ano"] == "ND").sum())
    n_inuteis = int((df["status"] == "unusable").sum())
    n_novos   = len(docs_novos_vg)
    paises_novos = len(set(d["country"] for d in docs_novos_vg)) if docs_novos_vg else 0

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.markdown(_metric_card("Total de documentos", n_total,   "indigo", "📄"), unsafe_allow_html=True)
    col2.markdown(_metric_card("Países únicos",        n_paises,  "blue",   "🌍"), unsafe_allow_html=True)
    col3.markdown(_metric_card("Sem data (ND)",         n_nd,      "amber",  "📅",
                               delta=f"{n_nd/n_total*100:.1f}% do total" if n_total else "",
                               delta_pos=False), unsafe_allow_html=True)
    col4.markdown(_metric_card("Inutilizáveis",         n_inuteis, "red",    "🚫",
                               delta=f"{n_inuteis/n_total*100:.1f}% do total" if n_total else "",
                               delta_pos=False), unsafe_allow_html=True)
    col5.markdown(_metric_card("Não treinados",         n_novos,   "purple", "🆕",
                               delta=f"{paises_novos} país(es)" if n_novos else "",
                               delta_pos=False), unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    col_a, col_b = st.columns([3, 2])

    with col_a:
        _section("Documentos por país (top 20)")
        por_pais = (
            df.groupby("country").size()
            .reset_index(name="total")
            .sort_values("total", ascending=False)
            .head(20)
        )
        st.bar_chart(por_pais.set_index("country")["total"], height=300)

    with col_b:
        _section("Distribuição de status")
        status_counts = df["status"].value_counts().reset_index()
        status_counts.columns = ["Status", "Total"]
        status_counts[""] = status_counts["Status"].map({
            "active":   "🟢",
            "unusable": "🔴",
        }).fillna("🟡")
        st.dataframe(
            status_counts[["", "Status", "Total"]],
            use_container_width=True,
            hide_index=True,
            height=200,
        )

        _section("Tipos de documento")
        tipo_counts = df["type"].value_counts().reset_index()
        tipo_counts.columns = ["Tipo", "Total"]
        st.dataframe(tipo_counts, use_container_width=True, hide_index=True, height=200)

    # ── Documentos novos ────────────────────────────────────────────────────
    _section("🆕 Modelos novos detectados (não treinados)")
    st.caption("Combinações (país / tipo / subtipo) presentes nos downloads mas ausentes nas referências e bancos de dados.")

    if docs_novos_vg:
        df_novos_vg = pd.DataFrame(docs_novos_vg).rename(
            columns={"country": "País", "type": "Tipo", "subtype": "Subtipo"}
        )
        st.dataframe(
            df_novos_vg.style.map(lambda _: "background-color: #f5f3ff; color: #5b21b6"),
            use_container_width=True,
            hide_index=True,
            height=min(380, 50 + len(df_novos_vg) * 35),
        )
        st.info(
            f"**{len(df_novos_vg)} modelo(s)** aguardando registro. Execute `inserir_documentos_de_pasta` "
            f"após adicionar a imagem UV de referência ao diretório `marcas_selecionadas_uv_ano`."
        )
    else:
        if reports_dir and (reports_dir / "documentos_novos.json").exists():
            st.success("✅ Nenhum modelo novo — todos os modelos já estão registrados.")
        else:
            st.info("Execute o pipeline para detectar modelos novos.")

    st.markdown("<br>", unsafe_allow_html=True)
    col_btn, _ = st.columns([2, 6])
    with col_btn:
        if st.button("⚠️ Marcar todos sem data como inutilizáveis", type="secondary"):
            count = _marcar_sem_data(db_path)
            st.success(f"{count} documentos marcados como 'unusable'.")
            st.rerun()

# ─── ABA: DOCUMENTOS ─────────────────────────────────────────────────────────

elif aba == "🗂️ Documentos":
    _page_header(
        "🗂️ Gerenciamento de Documentos",
        "Filtre, visualize e atualize o status dos documentos no banco.",
    )

    df = _carregar_documentos(db_path)

    # Filtros
    with st.container():
        st.markdown('<div class="ak-card">', unsafe_allow_html=True)
        col1, col2, col3 = st.columns(3)
        with col1:
            pais_sel = st.selectbox("🌍 País", ["Todos"] + sorted(df["country"].unique().tolist()))
        with col2:
            status_sel = st.selectbox("🔖 Status", ["Todos", "active", "unusable"])
        with col3:
            ano_sel = st.selectbox("📅 Ano", ["Todos", "ND"] + sorted(df[df["ano"] != "ND"]["ano"].unique().tolist()))
        st.markdown('</div>', unsafe_allow_html=True)

    df_filtrado = df.copy()
    if pais_sel != "Todos":
        df_filtrado = df_filtrado[df_filtrado["country"] == pais_sel]
    if status_sel != "Todos":
        df_filtrado = df_filtrado[df_filtrado["status"] == status_sel]
    if ano_sel != "Todos":
        df_filtrado = df_filtrado[df_filtrado["ano"] == ano_sel]

    _section(f"Resultados — {len(df_filtrado)} de {len(df)} documentos")

    st.dataframe(
        df_filtrado.style
            .map(lambda v: "background:#fee2e2; color:#991b1b" if v == "unusable" else
                           "background:#fef3c7; color:#92400e" if v == "ND" else
                           "background:#d1fae5; color:#065f46" if v == "active" else "",
                 subset=["status"])
            .map(lambda v: "background:#fef3c7; color:#92400e" if v == "ND" else "", subset=["ano"]),
        use_container_width=True,
        hide_index=True,
        height=420,
    )

    # Exportar para Jira
    _section("📦 Exportar pacote para Jira")
    st.caption("Gera um ZIP com uma amostra representativa por tipo de documento (canais: branca, UV e IR).")

    col_exp1, col_exp2 = st.columns([3, 1])
    with col_exp1:
        paises_com_downloads = []
        if downloads_dir and downloads_dir.exists():
            paises_com_downloads = sorted([p.name for p in downloads_dir.iterdir() if p.is_dir()])
        pais_jira = st.selectbox(
            "País para exportar",
            paises_com_downloads or sorted(df["country"].unique().tolist()),
            key="jira_pais",
        )

    with col_exp2:
        st.markdown("<br>", unsafe_allow_html=True)
        if downloads_dir and downloads_dir.exists() and pais_jira:
            zip_bytes = _criar_zip_jira(str(downloads_dir), pais_jira)
            if zip_bytes:
                st.download_button(
                    label="⬇️ Baixar ZIP",
                    data=zip_bytes,
                    file_name=f"jira_{pais_jira}.zip",
                    mime="application/zip",
                    use_container_width=True,
                )
            else:
                st.warning(f"Sem artefatos para {pais_jira}.")
        else:
            st.info("Configure a pasta de downloads.")

    # Rascunhos de anotação (GIMP)
    _section("🖌️ Gerar rascunhos de anotação (GIMP)")
    st.caption(
        "Monta um PSD por grupo (BASE + UV + IR + camada `0_FIBRAS_UV_OK` já com um "
        "rascunho automático das marcas, gerado via OpenCV) para você só precisar "
        "'dar uma polida' no GIMP em vez de desenhar do zero."
    )

    if st.button("🖌️ Gerar rascunhos para " + str(pais_jira), key="btn_gerar_rascunhos"):
        if not (downloads_dir and downloads_dir.exists() and pais_jira):
            st.warning("Configure a pasta de downloads e selecione um país.")
        else:
            zip_bytes_rascunho = _criar_zip_jira(str(downloads_dir), pais_jira)
            if not zip_bytes_rascunho:
                st.warning(f"Sem artefatos para {pais_jira}.")
            else:
                from pipeline.config import ANOTACAO_DIR
                from pipeline.tasks.annotation_tasks import processar_zip_para_rascunhos

                with st.spinner("Gerando rascunhos no GIMP... isso pode levar alguns minutos."):
                    resultados = processar_zip_para_rascunhos(zip_bytes_rascunho, ANOTACAO_DIR)

                sucessos = {g: p for g, p in resultados.items() if isinstance(p, Path)}
                falhas = {g: msg for g, msg in resultados.items() if not isinstance(msg, Path)}

                if sucessos:
                    st.success(f"✅ {len(sucessos)} PSD(s) gerado(s) em `{ANOTACAO_DIR}`:")
                    for grupo, psd_path in sucessos.items():
                        st.markdown(f"- `{psd_path.name}`")
                if falhas:
                    st.error(f"⚠️ {len(falhas)} grupo(s) com falha:")
                    for grupo, msg in falhas.items():
                        st.markdown(f"- **{grupo}**: {msg}")

    # Documentos novos
    _section("🆕 Modelos novos (não treinados)")
    st.caption("Detectados pelo pipeline — presentes nos downloads mas ausentes nas referências e bancos.")

    docs_novos_tab = _carregar_documentos_novos(reports_dir) if reports_dir else []
    if docs_novos_tab:
        df_novos_tab = pd.DataFrame(docs_novos_tab).rename(
            columns={"country": "País", "type": "Tipo", "subtype": "Subtipo"}
        )
        if pais_sel != "Todos":
            df_novos_tab = df_novos_tab[df_novos_tab["País"] == pais_sel]

        if not df_novos_tab.empty:
            st.dataframe(
                df_novos_tab.style.map(lambda _: "background:#f5f3ff; color:#5b21b6"),
                use_container_width=True,
                hide_index=True,
                height=min(380, 50 + len(df_novos_tab) * 35),
            )
            paises_novos_uniq = sorted(df_novos_tab["País"].unique())
            st.warning(
                f"**{len(df_novos_tab)} modelo(s) novo(s)** em {len(paises_novos_uniq)} país(es): "
                + ", ".join(f"`{p}`" for p in paises_novos_uniq)
            )
        else:
            st.success("✅ Nenhum modelo novo para o filtro selecionado.")
    else:
        if reports_dir and (reports_dir / "documentos_novos.json").exists():
            st.success("✅ Nenhum modelo novo — todos já estão registrados.")
        else:
            st.info("Execute o pipeline para detectar modelos novos.")

    # Alterar status
    _section("✏️ Alterar status individual")
    col_id, col_st, col_btn = st.columns([2, 2, 1])
    with col_id:
        doc_id_input = st.number_input("ID do documento", min_value=1, step=1)
    with col_st:
        novo_status = st.selectbox("Novo status", ["active", "unusable", "review"])
    with col_btn:
        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("💾 Atualizar", use_container_width=True):
            _atualizar_status(db_path, int(doc_id_input), novo_status)
            st.success(f"Documento {doc_id_input} → `{novo_status}`.")
            st.rerun()

# ─── ABA: GALERIA UV ──────────────────────────────────────────────────────────

elif aba == "🖼️ Galeria UV":
    _page_header(
        "🖼️ Galeria de Imagens UV",
        "Visualize as capturas ultravioleta extraídas dos artefatos por país.",
    )

    if not downloads_dir or not downloads_dir.exists():
        st.warning("Configure a pasta de downloads na barra lateral.")
        st.stop()

    paises_disponiveis = sorted(
        [p.name for p in downloads_dir.iterdir() if p.is_dir() and not p.name.startswith("_")]
    )

    if not paises_disponiveis:
        st.info("Nenhum país encontrado na pasta de downloads.")
        st.stop()

    col_sel, col_slider, _ = st.columns([2, 2, 4])
    with col_sel:
        pais_uv = st.selectbox("🌍 País", paises_disponiveis)
    with col_slider:
        cols_por_linha = st.slider("Imagens por linha", 2, 8, 5)

    imgs = _listar_imgs_uv(downloads_dir, pais_uv)

    if not imgs:
        st.info(f"Nenhuma imagem UV encontrada para **{pais_uv}**. Execute o pipeline para extrair.")
    else:
        _section(f"{len(imgs)} imagens UV — {pais_uv}")
        for i in range(0, len(imgs), cols_por_linha):
            cols = st.columns(cols_por_linha)
            for j, img_path in enumerate(imgs[i : i + cols_por_linha]):
                with cols[j]:
                    try:
                        st.image(str(img_path), caption=img_path.stem, use_container_width=True)
                    except Exception:
                        st.caption(img_path.name)

# ─── ABA: RELATÓRIO DE ERROS ─────────────────────────────────────────────────

elif aba == "📈 Relatório de Erros":
    _page_header(
        "📈 Relatório de Erros por País",
        "Distribuição de códigos de erro ICAO e NO_ICAO detectados pelo pipeline.",
    )

    if not reports_dir or not reports_dir.exists():
        st.warning("Configure a pasta de relatórios na barra lateral.")
        st.stop()

    relatorio = _carregar_relatorio(reports_dir)

    if not relatorio:
        st.info("Nenhum relatório encontrado. Execute o pipeline para gerar.")
        st.stop()

    paises_rel = sorted(relatorio.keys())
    col_sel, _ = st.columns([2, 6])
    with col_sel:
        pais_rel_sel = st.selectbox("🌍 País", ["Todos"] + paises_rel)

    if pais_rel_sel == "Todos":
        dados_rel = relatorio
    else:
        dados_rel = {pais_rel_sel: relatorio[pais_rel_sel]}

    linhas = []
    for pais, tipos in dados_rel.items():
        for tipo, erros_dict in tipos.items():
            for codigo, count in erros_dict.items():
                linhas.append({"País": pais, "Tipo": tipo, "Código/Termo": codigo, "Ocorrências": count})

    if linhas:
        df_rel = pd.DataFrame(linhas).sort_values(
            ["País", "Tipo", "Ocorrências"], ascending=[True, True, False]
        )

        # Métricas rápidas
        col1, col2, col3 = st.columns(3)
        col1.markdown(_metric_card("Total de ocorrências", int(df_rel["Ocorrências"].sum()), "indigo", "🔢"), unsafe_allow_html=True)
        col2.markdown(_metric_card("Países com erros", df_rel["País"].nunique(), "blue", "🌍"), unsafe_allow_html=True)
        col3.markdown(_metric_card("Tipos distintos de erro", df_rel["Código/Termo"].nunique(), "amber", "⚠️"), unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)
        _section("Tabela detalhada")
        st.dataframe(
            df_rel.style.background_gradient(subset=["Ocorrências"], cmap="Purples"),
            use_container_width=True,
            hide_index=True,
            height=480,
        )

        col_c1, col_c2 = st.columns(2)
        with col_c1:
            _section("Top países por ocorrências")
            por_pais_rel = (
                df_rel.groupby("País")["Ocorrências"].sum()
                .sort_values(ascending=False).head(20)
            )
            st.bar_chart(por_pais_rel, height=300)

        with col_c2:
            _section("ICAO vs NO_ICAO")
            por_tipo = df_rel.groupby("Tipo")["Ocorrências"].sum()
            st.bar_chart(por_tipo, height=300)
    else:
        st.info("Nenhum dado de erro encontrado.")
