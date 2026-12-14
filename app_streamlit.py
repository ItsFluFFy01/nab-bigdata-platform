"""PulseOps — Dark Enterprise AIOps Dashboard for NAB & SMD."""
import subprocess
import sys
import time

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

import dashboard_backend as be


# ---------------------------------------------------------------------
# Configuration et identité visuelle Dark Enterprise
# ---------------------------------------------------------------------
st.set_page_config(
    page_title="PulseOps | AIOps Monitoring",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="expanded",
)

C = {
    "bg": "#0B1220",
    "surface": "#111C2E",
    "surface_alt": "#172438",
    "sidebar": "#080F1C",
    "sidebar_active": "#14263B",
    "primary": "#22D3EE",
    "teal": "#06B6D4",
    "blue": "#60A5FA",
    "blue_light": "#93C5FD",
    "text": "#E5EDF7",
    "muted": "#94A3B8",
    "border": "#26364B",
    "green": "#22C55E",
    "orange": "#F59E0B",
    "red": "#F87171",
    "purple": "#A78BFA",
}

st.markdown(
    f"""
    <style>
    :root {{
        color-scheme: dark;
        --pulse-bg: {C['bg']};
        --pulse-primary: {C['primary']};
        --pulse-teal: {C['teal']};
    }}
    .stApp {{ background: {C['bg']}; color: {C['text']}; }}
    [data-testid="stHeader"] {{ background: rgba(11,18,32,.96); }}
    [data-testid="stToolbar"] {{ right: 1rem; }}
    .block-container {{ max-width: 1540px; padding-top: 1.35rem; padding-bottom: 2.5rem; }}

    /* Sidebar développée en permanence */
    [data-testid="stSidebar"] {{
        background: {C['sidebar']};
        border-right: 1px solid {C['border']};
        min-width: 295px !important;
        max-width: 315px !important;
    }}
    [data-testid="stSidebarCollapseButton"],
    [data-testid="collapsedControl"] {{
        display: none !important;
    }}
    [data-testid="stSidebar"] * {{ color: #DCE7F5; }}
    [data-testid="stSidebar"] [data-testid="stRadio"] label {{
        background: transparent; border: 1px solid transparent; border-radius: 9px;
        padding: .42rem .55rem; margin: 2px 0; transition: all .15s ease;
    }}
    [data-testid="stSidebar"] [data-testid="stRadio"] label:hover {{
        background: rgba(20, 38, 59, 0.55);
    }}
    [data-testid="stSidebar"] [data-testid="stRadio"] label:has(input:checked) {{
        background: {C['sidebar_active']}; border-color: #23445F;
    }}
    [data-testid="stSidebar"] hr {{ border-color: {C['border']}; }}

    h1, h2, h3, h4 {{ color: {C['text']} !important; letter-spacing: -.02em; }}
    h1 {{ font-size: 1.9rem !important; font-weight: 780 !important; }}
    h2 {{ font-size: 1.35rem !important; font-weight: 720 !important; }}
    h3 {{ font-size: 1.05rem !important; font-weight: 700 !important; }}
    p, label, .stCaption {{ color: {C['muted']}; }}

    [data-testid="stMetric"] {{
        background: {C['surface']}; border: 1px solid {C['border']};
        border-radius: 13px; padding: 15px 17px; box-shadow: 0 5px 18px rgba(0,0,0,.16);
    }}
    [data-testid="stMetricLabel"] p {{ color: {C['muted']} !important; font-size: .82rem; }}
    [data-testid="stMetricValue"] {{ color: {C['text']} !important; font-size: 1.65rem !important; font-weight: 760; }}
    [data-testid="stMetricDelta"] {{ font-size: .78rem; }}

    .pulse-hero {{
        background: linear-gradient(135deg, #0D182B 0%, #11223A 55%, #0D2D3A 100%);
        border: 1px solid #23445F;
        border-radius: 16px;
        padding: 1.25rem 1.5rem;
        margin-bottom: 1.15rem;
        box-shadow: 0 10px 28px rgba(0, 0, 0, 0.28);
    }}
    .pulse-hero-title {{
        color: {C['text']}; font-size: 1.45rem; font-weight: 780; margin: 0 0 .25rem 0;
        letter-spacing: -.02em;
    }}
    .pulse-hero-sub {{
        color: {C['muted']}; font-size: .9rem; margin: 0 0 .8rem 0;
    }}
    .pulse-pill-row {{ display: flex; flex-wrap: wrap; gap: .5rem; }}
    .pulse-pill {{
        display: inline-flex; align-items: center; gap: .4rem;
        padding: 5px 11px; border-radius: 20px; font-size: .76rem;
        font-weight: 650; background: #12283C; color: #E2F1FC; border: 1px solid #264866;
    }}
    .dot-ok {{ width: 8px; height: 8px; border-radius: 50%; background: {C['green']}; box-shadow: 0 0 8px {C['green']}; }}
    .dot-warn {{ width: 8px; height: 8px; border-radius: 50%; background: {C['orange']}; box-shadow: 0 0 8px {C['orange']}; }}
    .dot-err {{ width: 8px; height: 8px; border-radius: 50%; background: {C['red']}; box-shadow: 0 0 8px {C['red']}; }}

    .pulse-card {{
        background: {C['surface']}; border: 1px solid {C['border']};
        border-radius: 14px; padding: 16px 18px;
        box-shadow: 0 5px 18px rgba(0,0,0,.16); height: 100%;
    }}
    .pulse-card-nab {{ border-top: 3px solid {C['blue']}; }}
    .pulse-card-smd {{ border-top: 3px solid {C['teal']}; }}
    .pulse-winner {{
        background: linear-gradient(135deg, rgba(6,182,212,.14), rgba(34,197,94,.10));
        border: 1px solid rgba(34,211,238,.38);
        border-radius: 14px; padding: 15px 18px; margin-bottom: 1rem;
    }}
    .pulse-section {{ color: {C['text']}; font-weight: 720; font-size: 1.05rem; margin: 1.15rem 0 .55rem 0; }}
    .sb-status {{
        display: flex; justify-content: space-between; align-items: center;
        padding: 5px 9px; margin: 3px 0; border-radius: 8px;
        background: {C['surface']}; border: 1px solid {C['border']}; font-size: .78rem;
    }}

    div.stButton > button {{
        border-radius: 9px; border: 1px solid {C['border']};
        background: {C['surface_alt']}; color: {C['text']}; font-weight: 650; min-height: 2.55rem;
    }}
    div.stButton > button:hover {{ border-color: {C['primary']}; color: {C['primary']}; }}
    div.stButton > button[kind="primary"] {{ background: #0E7490; border-color: #0891B2; color: #F0FDFF; }}
    div[data-testid="stDataFrame"] {{ border: 1px solid {C['border']}; border-radius: 10px; overflow: hidden; }}
    [data-baseweb="select"] > div, [data-baseweb="input"] > div,
    [data-baseweb="textarea"] > div {{ background: {C['surface_alt']}; border-color: {C['border']}; }}
    input, textarea {{ color: {C['text']} !important; }}
    [data-testid="stTabs"] button {{ color: {C['muted']}; }}
    [data-testid="stTabs"] button[aria-selected="true"] {{ color: {C['primary']}; }}
    [data-testid="stAlert"] {{ background: {C['surface_alt']}; border: 1px solid {C['border']}; }}
    [data-testid="stExpander"] {{ background: {C['surface']}; border: 1px solid {C['border']}; border-radius: 10px; }}
    code, pre {{ background: #080F1C !important; color: #CDE7F7 !important; }}
    a {{ color: {C['primary']} !important; }}
    </style>
    """,
    unsafe_allow_html=True,
)

st.session_state.setdefault("proc", None)
st.session_state.setdefault("logs", "")


# ---------------------------------------------------------------------
# Fonctions communes & caches légers
# ---------------------------------------------------------------------
def simulateur_actif():
    proc = st.session_state.get("proc")
    return proc is not None and proc.poll() is None


@st.cache_data(ttl=15, show_spinner=False)
def cached_docker_status():
    return be.get_docker_status()


@st.cache_data(ttl=15, show_spinner=False)
def cached_kafka_topics():
    return be.get_kafka_topics_info()


@st.cache_data(ttl=20, show_spinner=False)
def cached_nab_overview():
    return be.load_nab_local_overview()


@st.cache_data(ttl=20, show_spinner=False)
def cached_smd_overview():
    return be.load_smd_local_overview(max_machines=28)


@st.cache_data(ttl=4, show_spinner=False)
def cached_scan(table: str, prefix: str = "", max_rows: int = 30000) -> tuple[pd.DataFrame, str | None]:
    return be.scan_hbase_table(be.DEFAULT_HBASE_REST, table, prefix=prefix, max_rows=max_rows)


def afficher(fig, hauteur=380):
    fig.update_layout(
        template="plotly_dark",
        height=hauteur,
        paper_bgcolor=C["surface"],
        plot_bgcolor=C["surface"],
        font=dict(family="Inter, Arial, sans-serif", color=C["text"], size=12),
        margin=dict(l=15, r=15, t=45, b=15),
        legend=dict(orientation="h", y=-0.22, x=0),
        hovermode="x unified",
    )
    fig.update_xaxes(showgrid=True, gridcolor="#26364B", zeroline=False)
    fig.update_yaxes(showgrid=True, gridcolor="#26364B", zeroline=False)
    st.plotly_chart(fig, width="stretch")


def cartes(valeurs):
    cols = st.columns(len(valeurs))
    for col, (titre, valeur) in zip(cols, valeurs.items()):
        col.metric(titre, valeur, border=True)


def section(titre, aide=None):
    st.markdown(f'<div class="pulse-section">{titre}</div>', unsafe_allow_html=True)
    if aide:
        st.caption(aide)


def lire(table, serie=None, max_rows=30000, use_cache=False):
    prefix = f"{serie}#" if serie else ""
    if use_cache:
        df, erreur = cached_scan(table, prefix=prefix, max_rows=max_rows)
    else:
        df, erreur = be.scan_hbase_table(
            be.DEFAULT_HBASE_REST, table, prefix=prefix, max_rows=max_rows
        )
    if erreur:
        st.warning(erreur)
    if not df.empty:
        df = df.copy()
        for col in df.columns.drop("rowkey", errors="ignore"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def ajouter_predictions(df, preds):
    if df.empty:
        return df
    if not preds.empty and {"rowkey", "prediction"}.issubset(preds.columns):
        keep = ["rowkey", "prediction"]
        if "score" in preds.columns:
            keep.append("score")
        return df.merge(preds[keep].drop_duplicates("rowkey"), on="rowkey", how="left")
    df = df.copy()
    df["prediction"] = float("nan")
    df["score"] = float("nan")
    return df


def calculer_mesures(df):
    """Calcule les métriques uniquement sur les lignes avec label et prédiction."""
    if df.empty or not {"label", "prediction"}.issubset(df.columns):
        return None
    d = df.dropna(subset=["label", "prediction"]).copy()
    if d.empty:
        return None
    d["label"] = pd.to_numeric(d["label"], errors="coerce")
    d["prediction"] = pd.to_numeric(d["prediction"], errors="coerce")
    d = d.dropna(subset=["label", "prediction"])
    if d.empty:
        return None
    y = d["label"].astype(int)
    p = d["prediction"].astype(int)
    tp = int(((y == 1) & (p == 1)).sum())
    tn = int(((y == 0) & (p == 0)).sum())
    fp = int(((y == 0) & (p == 1)).sum())
    fn = int(((y == 1) & (p == 0)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    accuracy = (tp + tn) / (tp + tn + fp + fn) if tp + tn + fp + fn else 0.0
    return {
        "TP": tp, "TN": tn, "FP": fp, "FN": fn,
        "Précision": precision, "Rappel": recall, "F1": f1, "Accuracy": accuracy,
        "lignes": len(d),
    }


def _safe_load_batch(dataset_key: str) -> tuple[pd.DataFrame, dict]:
    try:
        return be.load_batch_artifacts(dataset_key)
    except Exception:
        return pd.DataFrame(), {}


# ---------------------------------------------------------------------
# Barre latérale permanente
# ---------------------------------------------------------------------
url = be.DEFAULT_HBASE_REST
hbase_ok, hbase_tables = be.check_hbase_rest(url)
spark_status = be.get_spark_streaming_status()

with st.sidebar:
    st.markdown("## 📡 PULSEOPS AIOPS")
    st.caption("SERVER INTELLIGENCE PLATFORM")
    st.markdown("---")
    page = st.radio(
        "ESPACE DE TRAVAIL",
        [
            "Overview",
            "Datasets Explorer",
            "Live Monitoring",
            "Anomaly Detection",
            "Pipeline & Infrastructure",
        ],
        label_visibility="visible",
    )
    st.markdown("---")
    dkey = st.radio("DATASET ACTIF", ["NAB", "SMD"], horizontal=True).lower()
    smd = dkey == "smd"
    spark_actif = spark_status.get(dkey, False)
    _, sidebar_cfg = _safe_load_batch(dkey)

    st.markdown("---")
    st.caption("SANTÉ TEMPS RÉEL")
    st.markdown(
        f"""
        <div class="sb-status"><span>HBase REST</span><span>{'🟢 Connecté' if hbase_ok else '🔴 Hors ligne'}</span></div>
        <div class="sb-status"><span>Spark Streaming ({dkey.upper()})</span><span>{'🟢 Actif' if spark_actif else '🟡 Veille'}</span></div>
        <div class="sb-status"><span>Producteur Kafka</span><span>{'🟢 En cours' if simulateur_actif() else '⚪ Arrêté'}</span></div>
        <div class="sb-status"><span>Modèle Batch</span><span>{'✅ ' + sidebar_cfg.get('modele', '—') if sidebar_cfg else '⚪ Non entraîné'}</span></div>
        """,
        unsafe_allow_html=True,
    )
    st.markdown("---")
    predictions_reelles_confirmees = st.checkbox(
        "Confirmer prédictions réelles Spark",
        value=False,
        help=(
            "À cocher uniquement après avoir vidé nab_predictions / smd_predictions "
            "et démarré le vrai Spark Streaming. Les scripts predictions_test*.py "
            "produisent des prédictions de démonstration."
        ),
    )

tbl_in, tbl_out = f"{dkey}_metrics", f"{dkey}_predictions"


# ---------------------------------------------------------------------
# 1. OVERVIEW
# ---------------------------------------------------------------------
def page_overview():
    st.title("Overview")
    st.caption("Vue globale de la plateforme NAB & SMD · supervision Big Data et AIOps.")

    _, model_cfg = _safe_load_batch(dkey)
    pill_hb = f'<span class="dot-ok"></span>HBase REST ({len(hbase_tables)} tables)' if hbase_ok else '<span class="dot-err"></span>HBase Hors ligne'
    pill_sp = f'<span class="dot-ok"></span>Spark Streaming {dkey.upper()} Actif' if spark_actif else f'<span class="dot-warn"></span>Spark {dkey.upper()} En veille'
    pill_sim = '<span class="dot-ok"></span>Simulateur Kafka En cours' if simulateur_actif() else '<span class="dot-warn"></span>Simulateur En veille'
    pill_mdl = f'<span class="dot-ok"></span>Modèle {dkey.upper()} : {model_cfg.get("modele", "—")}' if model_cfg else f'<span class="dot-warn"></span>Modèle {dkey.upper()} non entraîné'

    st.markdown(
        f"""
        <div class="pulse-hero">
          <div class="pulse-hero-title">Centre de Commandement Streaming & Batch — {dkey.upper()}</div>
          <div class="pulse-hero-sub">
            Chaîne temps réel <strong>Kafka → Flume → HBase → Spark ML & Spark Streaming → Zeppelin & Streamlit</strong>
          </div>
          <div class="pulse-pill-row">
            <div class="pulse-pill">{pill_hb}</div>
            <div class="pulse-pill">{pill_sp}</div>
            <div class="pulse-pill">{pill_sim}</div>
            <div class="pulse-pill">{pill_mdl}</div>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    if smd:
        reference_observations = "≈ 708 405"
        observation_label = "Observations référence · SMD"
        train_machines = set(be.list_smd_machines("train"))
        test_machines = set(be.list_smd_machines("test"))
        n_m = len(train_machines & test_machines)
        machine_value = str(n_m) if n_m else "—"
        machine_label = "Machines surveillées"
        machine_help = "28 attendues si le dataset SMD complet est chargé."
        metric_for_chart = "m0"
    else:
        reference_observations = "≈ 46 274"
        observation_label = "Observations référence · NAB"
        series_list = be.list_nab_series("all")
        machine_value = str(len(series_list)) if series_list else "—"
        machine_label = "Séries NAB disponibles"
        machine_help = "8 séries d'entraînement + 2 séries streaming."
        metric_for_chart = "value"

    predictions_df = pd.DataFrame()
    real_predictions_ready = bool(
        predictions_reelles_confirmees and spark_actif and model_cfg
    )
    if real_predictions_ready and hbase_ok:
        predictions_df = lire(tbl_out, None, max_rows=20000, use_cache=True)
        if not predictions_df.empty and "prediction" in predictions_df:
            predictions_df["prediction"] = pd.to_numeric(predictions_df["prediction"], errors="coerce")
        else:
            predictions_df = pd.DataFrame()

    if not real_predictions_ready:
        anomaly_value = "—"
        anomaly_help = "Disponible après confirmation du vrai modèle Spark dans la barre latérale."
    elif predictions_df.empty:
        anomaly_value = "—"
        anomaly_help = "Aucune prédiction exploitable dans HBase pour le moment."
    else:
        anomaly_value = f"{int((predictions_df['prediction'] == 1).sum()):,}".replace(",", " ")
        anomaly_help = "Alertes prédites dans les lignes HBase consultées (max 20 000)."

    k1, k2, k3, k4 = st.columns(4)
    k1.metric(observation_label, reference_observations)
    k2.metric("Anomalies détectées", anomaly_value)
    k3.metric(machine_label, machine_value)
    k4.metric("État du stockage", "Connected" if hbase_ok else "Disconnected")
    st.caption(
        "Le volume d'observations est une référence historique issue du README, pas un compteur live. "
        + anomaly_help + " " + machine_help
    )
    if not predictions_reelles_confirmees:
        st.info(
            "Les scripts `predictions_test*.py` sont des bouchons de test. "
            "Cochez **Confirmer prédictions réelles Spark** dans la barre latérale une fois le vrai modèle lancé."
        )
    elif not spark_actif or not model_cfg:
        st.warning(
            "Le vrai Spark Streaming ou la configuration du modèle Batch n'est pas détecté(e). "
            "Pilotez-les depuis **Pipeline & Infrastructure**."
        )

    section("Pourquoi ces deux datasets ? (NAB & SMD)")
    col_d1, col_d2 = st.columns(2, gap="medium")
    with col_d1:
        st.markdown(
            """
            <div class="pulse-card pulse-card-nab">
              <h4>🔵 NAB — Numenta Anomaly Benchmark (Univarié)</h4>
              <p style="font-size:.87rem;">
                Métriques réelles <strong>AWS CloudWatch</strong> (EC2/RDS CPU, toutes les 5 min) sur <strong>10 séries</strong>
                (8 en entraînement Batch + 2 réservées au Streaming). Idéal pour modéliser les dérives et pics temporels
                via features glissantes (<code>z</code>, <code>delta</code>, <code>lag1..3</code>) avec <em>Z-Score</em>,
                <em>KMeans</em>, <em>GBTRegressor</em> et <em>Isolation Forest</em>.
              </p>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col_d2:
        st.markdown(
            """
            <div class="pulse-card pulse-card-smd">
              <h4>🟢 SMD — Server Machine Dataset (Multivarié 38D)</h4>
              <p style="font-size:.87rem;">
                Télémétrie industrielle de <strong>28 serveurs × 38 capteurs</strong> (<code>m0..m37</code> : CPU, mémoire,
                I/O disque, trafic réseau), avec jeu sain d'entraînement et jeu test annoté. Indispensable pour capter les
                <strong>ruptures de corrélation multi-capteurs</strong> via <em>PCA Reconstruction</em>, <em>KMeans 38D</em> et <em>Isolation Forest</em>.
              </p>
            </div>
            """,
            unsafe_allow_html=True,
        )

    section("Évolution des métriques dans le temps")
    ids = be.list_smd_machines("test")[:3] if smd else be.list_nab_series("all")
    frames = [lire(tbl_in, s, max_rows=20000, use_cache=True) for s in ids] if hbase_ok else []
    frames = [f for f in frames if not f.empty]
    metric_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if not metric_df.empty:
        metric_df["Instant"] = metric_df["rowkey"].astype(str).str.split("#").str[-1]
        metric_df["Entité"] = metric_df["rowkey"].astype(str).str.split("#").str[0]
        if metric_for_chart in metric_df.columns:
            metric_df[metric_for_chart] = pd.to_numeric(metric_df[metric_for_chart], errors="coerce")
            sample_df = (
                metric_df.dropna(subset=[metric_for_chart])
                .sort_values("rowkey")
                .groupby("Entité", group_keys=False)
                .tail(180)
            )
            fig = px.line(
                sample_df, x="Instant", y=metric_for_chart, color="Entité",
                title=f"Évolution de {metric_for_chart} · aperçu multi-entités HBase ({sample_df['Entité'].nunique()} entité(s))",
                color_discrete_sequence=px.colors.qualitative.Safe,
            )
            afficher(fig, 360)
        else:
            st.info(f"La colonne {metric_for_chart} n'est pas présente dans {tbl_in}.")
    else:
        st.info("Aucune observation n'est actuellement lisible dans HBase.")

    c1, c2 = st.columns([1.2, 1])
    with c1:
        section("Observations normales / anormales")
        if not metric_df.empty and "label" in metric_df:
            labels = pd.to_numeric(metric_df["label"], errors="coerce").fillna(0).astype(int)
            counts = pd.DataFrame({
                "Classe": ["Normales", "Anormales"],
                "Observations": [int((labels == 0).sum()), int((labels == 1).sum())],
            })
            fig = px.pie(
                counts, names="Classe", values="Observations", hole=.62,
                color="Classe", color_discrete_map={"Normales": C["teal"], "Anormales": C["orange"]},
            )
            fig.update_traces(textposition="outside", textinfo="percent+label")
            afficher(fig, 300)
            st.caption("Répartition calculée sur l'échantillon HBase consulté, à partir des labels de référence.")
        else:
            st.info("Répartition indisponible : labels non présents dans l'échantillon HBase.")
    with c2:
        section("État du pipeline")
        health = pd.DataFrame({
            "Composant": ["HBase REST", "Spark Streaming", "Modèle Batch", "Prédictions HBase"],
            "État": [
                "Connected" if hbase_ok else "Disconnected",
                "Running" if spark_actif else "Stopped",
                model_cfg.get("modele", "Non entraîné"),
                "Disponibles" if real_predictions_ready and not predictions_df.empty else "—",
            ],
        })
        st.dataframe(health, hide_index=True, width="stretch")
        st.metric("Tables HBase détectées", len(hbase_tables) if hbase_ok else "—")

    section("Anomalies récentes")
    if real_predictions_ready and not predictions_df.empty and "prediction" in predictions_df:
        recent = predictions_df[predictions_df["prediction"] == 1].copy()
        if not recent.empty:
            recent["Entité"] = recent["rowkey"].astype(str).str.split("#").str[0]
            recent["Type"] = "Anomalie prédite"
            recent["Statut"] = "Détectée"
            cols = [c for c in ["Entité", "Type", "Statut", "rowkey", "score"] if c in recent]
            st.dataframe(recent[cols].tail(10).iloc[::-1], hide_index=True, width="stretch")
        else:
            st.info("Aucune anomalie prédite dans les lignes consultées.")
    else:
        st.caption("Machine / Série : —   ·   Type : —   ·   Statut : en attente de prédictions réelles")


# ---------------------------------------------------------------------
# 2. DATASETS EXPLORER
# ---------------------------------------------------------------------
def page_datasets():
    st.title("Datasets Explorer")
    st.caption("Explorer les séries temporelles, les machines, les corrélations 38D et les labels de référence.")
    tab_nab, tab_smd = st.tabs(["NAB (AWS CloudWatch)", "SMD (28 Machines × 38 Métriques)"])

    with tab_nab:
        overview = cached_nab_overview()
        if overview.empty:
            st.warning("Aucun fichier NAB local trouvé dans `simulateur/data`.")
        else:
            overview = overview.copy()
            overview["Fichier CSV"] = overview["Série"].astype(str) + ".csv"
            cartes({
                "Séries": len(overview),
                "Points": f"{int(overview['Points'].sum()):,}".replace(",", " "),
                "Points anormaux": f"{int(overview['Points anormaux'].sum()):,}".replace(",", " "),
                "Fenêtres d'anomalies": int(overview["Fenêtres d'anomalies"].sum()),
            })
            section("Catalogue des séries NAB")
            st.dataframe(overview, hide_index=True, width="stretch")

            choices = be.list_nab_series("all")
            if choices:
                chosen = st.selectbox("Sélectionner une série NAB", choices, key="nab_explorer_series")
                df = be.load_nab_local_series(chosen)
                if not df.empty:
                    section(f"Exploration de {chosen}")
                    c1, c2, c3 = st.columns(3)
                    c1.metric("Observations", len(df))
                    c2.metric("Anomalies", int(df["label"].sum()))
                    c3.metric("Taux d'anomalie", f"{100 * df['label'].mean():.2f}%")
                    fig = go.Figure()
                    fig.add_trace(go.Scatter(
                        x=df["timestamp"], y=df["value"], mode="lines",
                        name="Valeur", line=dict(color=C["blue"], width=1.5),
                    ))
                    anomalous = df[df["label"] == 1]
                    fig.add_trace(go.Scatter(
                        x=anomalous["timestamp"], y=anomalous["value"],
                        mode="markers", name="Anomalie de référence",
                        marker=dict(color=C["orange"], size=7),
                    ))
                    fig.update_layout(title="Série temporelle et fenêtres d'anomalies")
                    afficher(fig, 400)
                    dist = pd.DataFrame({
                        "Classe": ["Normales", "Anormales"],
                        "Observations": [int((df["label"] == 0).sum()), int((df["label"] == 1).sum())],
                    })
                    fig_dist = px.pie(
                        dist, names="Classe", values="Observations", hole=.58,
                        color="Classe", color_discrete_map={"Normales": C["teal"], "Anormales": C["orange"]},
                        title="Répartition des labels NAB",
                    )
                    afficher(fig_dist, 300)
                    with st.expander("Aperçu des observations"):
                        st.dataframe(df.tail(100), hide_index=True, width="stretch")

    with tab_smd:
        overview_smd = cached_smd_overview()
        machines = be.list_smd_machines("all")
        if not machines:
            st.warning("Aucune donnée SMD locale trouvée dans `simulateur/data_smd/`.")
        else:
            train_total = int(overview_smd["Points Train (normal)"].sum()) if not overview_smd.empty else 0
            anomaly_total = int(overview_smd["Anomalies Test"].sum()) if not overview_smd.empty else 0
            cartes({
                "Machines disponibles": len(machines),
                "Métriques / machine": 38,
                "Points train (total)": f"{train_total:,}".replace(",", " "),
                "Anomalies test (total)": f"{anomaly_total:,}".replace(",", " "),
            })
            st.caption("Récapitulatif des machines SMD locales (jusqu'à 28 serveurs).")
            st.dataframe(overview_smd, hide_index=True, width="stretch")

            c_sel1, c_sel2, c_sel3 = st.columns([1.4, 1, 1.3])
            machine = c_sel1.selectbox("Sélectionner une machine", machines, key="smd_explorer_machine")
            split = c_sel2.selectbox("Partition", ["test", "train"], key="smd_explorer_split")
            max_rows = c_sel3.slider("Lignes à charger", 500, 10000, 4000, 500)
            df = be.load_smd_local_machine(machine, split=split, max_rows=max_rows)
            if not df.empty:
                section(f"Exploration de {machine}")
                c1, c2, c3 = st.columns(3)
                c1.metric("Observations chargées", len(df))
                c2.metric("Variables", 38)
                c3.metric("Anomalies de référence", int(df["label"].sum()) if "label" in df else 0)
                metric_choices = [f"m{i}" for i in range(38)]
                selected_metrics = st.multiselect(
                    "Métriques à visualiser", metric_choices, default=["m0", "m1", "m2"],
                    max_selections=8,
                )
                if selected_metrics:
                    long_df = df.melt(
                        id_vars=["step", "label"],
                        value_vars=selected_metrics,
                        var_name="Métrique", value_name="Valeur",
                    )
                    fig = px.line(
                        long_df, x="step", y="Valeur", color="Métrique",
                        title="Évolution des métriques sélectionnées",
                        color_discrete_sequence=px.colors.qualitative.Safe,
                    )
                    afficher(fig, 400)

                section("Heatmaps multivariées des 38 capteurs SMD")
                matrix_values = df[[f"m{i}" for i in range(38)]].apply(pd.to_numeric, errors="coerce")
                c_h1, c_h2 = st.columns(2)
                with c_h1:
                    corr = matrix_values.corr().fillna(0)
                    fig_corr = px.imshow(
                        corr, aspect="auto", color_continuous_scale="RdBu_r",
                        zmin=-1, zmax=1, title="Matrice de corrélation · 38 variables",
                    )
                    afficher(fig_corr, 460)
                with c_h2:
                    row_count = min(250, len(matrix_values))
                    heat = matrix_values.tail(row_count).copy()
                    std = heat.std().replace(0, 1).fillna(1)
                    scaled = ((heat - heat.mean()) / std).T
                    fig_heat = px.imshow(
                        scaled, aspect="auto", color_continuous_scale="RdBu_r",
                        title=f"Comportement temporel standardisé ({row_count} derniers steps)",
                        labels={"x": "Index temporel", "y": "Variable", "color": "Z-score"},
                    )
                    afficher(fig_heat, 460)

                with st.expander("Aperçu des observations"):
                    st.dataframe(df.tail(100), hide_index=True, width="stretch")


# ---------------------------------------------------------------------
# 3. LIVE MONITORING (Actualisation toutes les 5 secondes si activée)
# ---------------------------------------------------------------------
def vue_directe(serie, metrics_selected, n, dataset_key, window=None):
    if not hbase_ok:
        st.error("HBase REST est inaccessible. Vérifiez les conteneurs dans Pipeline & Infrastructure.")
        return
    table_in = f"{dataset_key}_metrics"
    table_out = f"{dataset_key}_predictions"
    df = lire(table_in, serie, max_rows=15000)
    preds = lire(table_out, serie, max_rows=15000)
    if df.empty:
        st.info("Aucune donnée HBase pour cette sélection. Lancez le flux depuis Pipeline & Infrastructure.")
        return
    df = ajouter_predictions(df, preds)
    df = df.sort_values("rowkey").reset_index(drop=True)
    df = df.tail(n).copy()
    df["Instant"] = df["rowkey"].astype(str).str.split("#").str[-1]
    if window and len(df) > 1:
        lo, hi = window
        df = df.iloc[max(0, lo):min(len(df), hi + 1)].copy()

    label = pd.to_numeric(df.get("label", pd.Series(0, index=df.index)), errors="coerce").fillna(0)
    prediction = pd.to_numeric(df.get("prediction", pd.Series(index=df.index, dtype=float)), errors="coerce")
    alerts = prediction == 1
    real = label == 1
    metrics = calculer_mesures(df) if predictions_reelles_confirmees and spark_actif else None
    _, cfg_live = _safe_load_batch(dataset_key)
    seuil_live = float(cfg_live["seuil"]) if cfg_live and "seuil" in cfg_live else None

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("État Spark", "🟢 Actif" if spark_status.get(dataset_key, False) else "🟡 Arrêté")
    c2.metric("Alertes modèle", int(alerts.sum()) if predictions_reelles_confirmees and spark_actif else "—")
    c3.metric("Anomalies réelles", int(real.sum()))
    c4.metric("F1 sur fenêtre", f"{metrics['F1']:.3f}" if metrics else "—")

    if not predictions_reelles_confirmees:
        st.info("Les alertes et métriques modèle restent masquées tant que la provenance réelle n'est pas confirmée dans la barre latérale.")

    section("Signal temps réel, anomalies & score")
    available_metrics = [m for m in metrics_selected if m in df.columns]
    if not available_metrics:
        st.warning("Aucune métrique sélectionnée n'est présente dans les données HBase.")
        return

    show_score = "score" in df.columns and df["score"].notna().any() and predictions_reelles_confirmees and spark_actif
    n_rows = 2 if show_score else 1
    fig = make_subplots(
        rows=n_rows, cols=1, shared_xaxes=True, vertical_spacing=0.09,
        row_heights=[0.64, 0.36] if show_score else [1.0],
        subplot_titles=(
            ["Métriques, labels réels et prédictions Spark", "Score d'anomalie continu vs Seuil"]
            if show_score else ["Métriques, labels réels et prédictions Spark"]
        ),
    )

    for metric_name in available_metrics:
        fig.add_trace(
            go.Scatter(
                x=df["Instant"], y=pd.to_numeric(df[metric_name], errors="coerce"),
                mode="lines", name=metric_name, line=dict(width=1.6),
            ),
            row=1, col=1,
        )
        real_df = df[real]
        if not real_df.empty:
            fig.add_trace(
                go.Scatter(
                    x=real_df["Instant"], y=real_df[metric_name], mode="markers",
                    name="Anomalie réelle", marker=dict(color=C["red"], size=7),
                    showlegend=(metric_name == available_metrics[0]),
                ),
                row=1, col=1,
            )
        if predictions_reelles_confirmees and spark_actif:
            alert_df = df[alerts]
            if not alert_df.empty:
                fig.add_trace(
                    go.Scatter(
                        x=alert_df["Instant"], y=alert_df[metric_name], mode="markers",
                        name="Alerte prédite (Spark)",
                        marker=dict(color=C["orange"], size=10, symbol="diamond-open", line=dict(width=2)),
                        showlegend=(metric_name == available_metrics[0]),
                    ),
                    row=1, col=1,
                )

    if show_score:
        score_df = df.dropna(subset=["score"]).copy()
        fig.add_trace(
            go.Scatter(
                x=score_df["Instant"], y=score_df["score"], mode="lines",
                name="Score d'anomalie", line=dict(color=C["purple"], width=1.6),
                fill="tozeroy", fillcolor="rgba(167, 139, 250, 0.14)",
            ),
            row=2, col=1,
        )
        if seuil_live is not None:
            fig.add_hline(
                y=seuil_live, line_dash="dash", line_color=C["red"],
                annotation_text=f"Seuil = {seuil_live:.3f}", row=2, col=1,
            )

    afficher(fig, 520 if show_score else 420)

    section("Dernières observations HBase")
    show_cols = [c for c in ["rowkey", *available_metrics, "label", "prediction", "score"] if c in df.columns]
    st.dataframe(df[show_cols].tail(30).iloc[::-1], hide_index=True, width="stretch")


def page_live():
    st.title("Live Monitoring")
    st.caption("Suivi en direct des événements Kafka archivés dans HBase et des prédictions Spark Streaming.")
    c1, c2, c3, c4 = st.columns([1.8, 1.8, 1.3, 1.1])
    if smd:
        machines = be.list_smd_machines("all")
        if not machines:
            st.warning("Aucune machine SMD locale trouvée.")
            return
        serie = c1.selectbox("Machine", machines, key="live_machine")
        y = c2.multiselect("Métriques (m0..m37)", [f"m{i}" for i in range(38)], default=["m0", "m1"], max_selections=8)
        n = c3.select_slider("Points affichés", [200, 500, 800, 1500, 3000], value=800, key="live_n_smd")
    else:
        series = be.list_nab_series("all")
        if not series:
            st.warning("Aucune série NAB locale trouvée.")
            return
        serie = c1.selectbox("Série", series, key="live_nab_series")
        y = ["value"]
        c2.text_input("Métrique suivie", value="value (CPU %)", disabled=True)
        n = c3.select_slider("Points affichés", [200, 500, 1000, 2000, 4000], value=1000, key="live_n_nab")

    if not y:
        st.warning("Sélectionnez au moins une métrique.")
        return

    auto = c4.toggle("Actualisation auto (5s)", value=simulateur_actif() or spark_actif, key="live_auto_5s")
    st.caption("Actualisation automatique toutes les **5 secondes** via fragment Streamlit lorsque l'option est activée.")


    window = None

    st.fragment(run_every=5 if auto else None)(vue_directe)(serie, y, n, dkey, window)


# ---------------------------------------------------------------------
# 4. ANOMALY DETECTION
# ---------------------------------------------------------------------
def page_anomalies():
    st.title("Anomaly Detection")
    st.caption("Benchmark des modèles Spark ML (Batch) et évaluation des prédictions en direct (Streaming).")

    # --- A. Résultats Batch Spark ML (comparaison.csv & config.json) ---
    df_comp, model_cfg = _safe_load_batch(dkey)
    section(f"1. Modèles Batch Spark ML — {dkey.upper()}")
    if df_comp.empty or not model_cfg:
        st.info(
            f"Aucun artefact d'entraînement trouvé pour {dkey.upper()}. "
            "Lancez l'entraînement depuis **Pipeline & Infrastructure**."
        )
    else:
        best_name = model_cfg.get("modele", "—")
        best_seuil = float(model_cfg.get("seuil", 0.0))
        match = df_comp[df_comp["modele"] == best_name]
        best_row = match.iloc[0] if not match.empty else df_comp.iloc[-1]

        st.markdown(
            f"""
            <div class="pulse-winner">
              <h4 style="margin:0 0 .35rem 0;">🏆 Modèle retenu ({dkey.upper()}) : <code>{best_name}</code></h4>
              <p style="margin:0; font-size:.9rem; color:{C['text']};">
                Seuil optimal (validation) : <code>{best_seuil:.4f}</code> ·
                <strong>F1 Test :</strong> {best_row['f1']:.3f} ·
                <strong>Précision :</strong> {best_row['precision']:.3f} ·
                <strong>Rappel :</strong> {best_row['rappel']:.3f} ·
                <strong>ROC-AUC :</strong> {best_row['auc']:.3f}
              </p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        col_b1, col_b2 = st.columns([1.3, 1])
        with col_b1:
            df_melt = df_comp.melt(
                id_vars=["modele"], value_vars=["precision", "rappel", "f1", "auc"],
                var_name="Métrique", value_name="Score",
            )
            fig_bar = px.bar(
                df_melt, x="modele", y="Score", color="Métrique", barmode="group",
                text_auto=".2f", title=f"Comparaison des {len(df_comp)} modèles ({dkey.upper()})",
                color_discrete_sequence=[C["blue"], C["teal"], C["orange"], C["purple"]],
            )
            fig_bar.update_yaxes(range=[0, 1.05])
            afficher(fig_bar, 340)
        with col_b2:
            radar_cols = ["precision", "rappel", "f1", "auc"]
            fig_rad = go.Figure()
            palette = [C["muted"], C["blue"], C["teal"], C["orange"]]
            for idx, (_, row) in enumerate(df_comp.iterrows()):
                vals = [float(row[m]) for m in radar_cols]
                vals.append(vals[0])
                fig_rad.add_trace(go.Scatterpolar(
                    r=vals, theta=[*radar_cols, radar_cols[0]], fill="toself",
                    name=row["modele"], line=dict(color=palette[idx % len(palette)]), opacity=0.65,
                ))
            fig_rad.update_layout(
                polar=dict(
                    bgcolor=C["surface_alt"],
                    radialaxis=dict(visible=True, range=[0, 1], gridcolor=C["border"]),
                    angularaxis=dict(gridcolor=C["border"]),
                ),
                title="Profil Précision / Rappel / F1 / AUC",
            )
            afficher(fig_rad, 340)

        with st.expander("Tableau comparatif détaillé (`comparaison.csv`)"):
            st.dataframe(
                df_comp.style.format({
                    "seuil": "{:.4f}", "f1_val": "{:.4f}",
                    "precision": "{:.4f}", "rappel": "{:.4f}",
                    "f1": "{:.4f}", "auc": "{:.4f}",
                }),
                hide_index=True, width="stretch",
            )

    st.markdown("---")
    section("2. Évaluation Streaming en direct (HBase)")
    if not hbase_ok:
        st.error("HBase REST est inaccessible. Les prédictions en direct ne peuvent pas être consultées.")
        return

    c_a1, c_a2 = st.columns(2)
    if smd:
        choices = be.list_smd_machines("all")
        if not choices:
            st.warning("Aucune machine SMD disponible.")
            return
        selected = c_a1.selectbox("Machine", choices, key="anomaly_machine")
        metric = c_a2.selectbox("Métrique du signal", [f"m{i}" for i in range(38)], key="anomaly_metric")
    else:
        choices = be.list_nab_series("all")
        if not choices:
            st.warning("Aucune série NAB disponible.")
            return
        selected = c_a1.selectbox("Série", choices, key="anomaly_series")
        c_a2.text_input("Métrique", value="value", disabled=True)
        metric = "value"

    df = lire(tbl_in, selected, max_rows=30000)
    preds = lire(tbl_out, selected, max_rows=30000)
    if df.empty:
        st.info("Aucune observation trouvée dans HBase pour cette sélection.")
        return
    df = ajouter_predictions(df, preds).sort_values("rowkey").reset_index(drop=True)
    metrics = calculer_mesures(df) if predictions_reelles_confirmees and spark_actif and model_cfg else None

    if metrics is None:
        st.warning(
            "Les métriques Streaming en direct sont masquées. Pour les afficher : "
            "1) confirmez la provenance réelle dans la barre latérale, 2) assurez-vous que Spark Streaming est actif."
        )
        c_m1, c_m2 = st.columns(2)
        c_m1.metric("Observations HBase consultées", len(df))
        c_m2.metric("Lignes avec prédiction", int(df["prediction"].notna().sum()))
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Precision", f"{metrics['Précision']:.3f}")
    c2.metric("Recall", f"{metrics['Rappel']:.3f}")
    c3.metric("F1-score", f"{metrics['F1']:.3f}")
    c4.metric("Accuracy", f"{metrics['Accuracy']:.3f}")
    st.caption(f"Calculé sur {metrics['lignes']:,} lignes avec label + prédiction dans HBase.")

    fp_col, fn_col = st.columns(2)
    fp_col.metric("Faux positifs (FP)", metrics["FP"])
    fn_col.metric("Faux négatifs (FN)", metrics["FN"])

    c_cm1, c_cm2 = st.columns(2)
    with c_cm1:
        matrix = pd.DataFrame(
            [[metrics["TN"], metrics["FP"]], [metrics["FN"], metrics["TP"]]],
            index=["Réel normal", "Réel anomalie"],
            columns=["Prédit normal", "Prédit anomalie"],
        )
        fig = px.imshow(
            matrix, text_auto=True, aspect="auto",
            color_continuous_scale=["#1E3A5F", "#06B6D4"],
            labels=dict(x="Prédiction", y="Classe réelle", color="Nombre"),
            title="Matrice de confusion",
        )
        afficher(fig, 320)
    with c_cm2:
        outcomes = pd.DataFrame({
            "Résultat": ["Vrai négatif", "Faux positif", "Faux négatif", "Vrai positif"],
            "Nombre": [metrics["TN"], metrics["FP"], metrics["FN"], metrics["TP"]],
        })
        fig_out = px.bar(
            outcomes, x="Résultat", y="Nombre", color="Résultat",
            color_discrete_map={
                "Vrai négatif": C["teal"], "Faux positif": C["orange"],
                "Faux négatif": C["red"], "Vrai positif": C["blue"],
            },
            title="Répartition des prédictions",
        )
        afficher(fig_out, 320)

    if metric in df.columns:
        df["Instant"] = df["rowkey"].astype(str).str.split("#").str[-1]
        real = pd.to_numeric(df["label"], errors="coerce") == 1
        pred = pd.to_numeric(df["prediction"], errors="coerce") == 1
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=df["Instant"], y=df[metric], mode="lines", name=metric,
            line=dict(color=C["blue"], width=1.5),
        ))
        fig.add_trace(go.Scatter(
            x=df.loc[real, "Instant"], y=df.loc[real, metric],
            mode="markers", name="Label réel", marker=dict(color=C["red"], size=7),
        ))
        fig.add_trace(go.Scatter(
            x=df.loc[pred, "Instant"], y=df.loc[pred, metric],
            mode="markers", name="Prédiction anomalie",
            marker=dict(color=C["orange"], size=10, symbol="diamond-open", line=dict(width=2)),
        ))
        fig.update_layout(title="Signal, anomalies réelles et anomalies prédites")
        afficher(fig, 390)

    section("Échantillon des prédictions")
    cols = ["rowkey", "label", "prediction"]
    if "score" in df.columns:
        cols.append("score")
    st.dataframe(df.dropna(subset=["prediction"])[cols].tail(100).iloc[::-1], hide_index=True, width="stretch")


# ---------------------------------------------------------------------
# 5. PIPELINE & INFRASTRUCTURE
# ---------------------------------------------------------------------
def page_pipeline():
    st.title("Pipeline & Infrastructure")
    st.caption("État des services Docker, architecture des flux, automatisation Batch & Streaming.")

    section("État des services Docker")
    if st.button("🔄 Actualiser l'état Docker / Kafka"):
        st.cache_data.clear()
        st.rerun()
    services = pd.DataFrame(cached_docker_status())
    if not services.empty:
        services["État"] = services["up"].map({True: "🟢 En ligne", False: "🔴 Arrêté"})
        c1, c2, c3 = st.columns(3)
        c1.metric("Services déclarés", len(services))
        c2.metric("En ligne", int(services["up"].sum()))
        c3.metric("À vérifier", int((~services["up"]).sum()))
        st.dataframe(
            services[["service", "container", "role", "État", "port"]],
            hide_index=True, width="stretch",
        )

    section("Architecture des flux · vue interactive")
    st.caption("Le flux métriques alimente Flume/HBase (historique) et Spark Streaming. Les prédictions reviennent via Kafka → Flume → HBase.")
    flow = go.Figure(data=[go.Sankey(
        arrangement="snap",
        node=dict(
            pad=22, thickness=18,
            line=dict(color=C["border"], width=1),
            label=[
                "Python Producer\nNAB / SMD", "Kafka\nmetrics_*", "Flume\ningestion",
                "HBase\n*_metrics", "Spark Streaming\ndétection", "Kafka\npredictions_*",
                "HBase\n*_predictions",
            ],
            color=[C["blue"], C["teal"], C["purple"], C["blue"], C["orange"], C["teal"], C["blue"]],
        ),
        link=dict(
            source=[0, 1, 2, 1, 4, 5, 2],
            target=[1, 2, 3, 4, 5, 2, 6],
            value=[8, 7, 7, 6, 6, 5, 5],
            color=[
                "rgba(96,165,250,.35)", "rgba(6,182,212,.35)", "rgba(167,139,250,.35)",
                "rgba(6,182,212,.28)", "rgba(245,158,11,.35)", "rgba(6,182,212,.28)",
                "rgba(96,165,250,.35)",
            ],
        ),
    )])
    flow.update_layout(
        template="plotly_dark", height=360,
        paper_bgcolor=C["surface"], plot_bgcolor=C["surface"],
        font=dict(color=C["text"], size=12), margin=dict(l=12, r=12, t=18, b=18),
    )
    st.plotly_chart(flow, width="stretch")

    stage = st.selectbox(
        "Composant à inspecter",
        ["Python Producer", "Kafka", "Flume", "HBase", "Spark Streaming"],
        key="pipeline_stage",
    )
    stage_details = {
        "Python Producer": "Lit les fichiers NAB CSV ou SMD TXT et publie les événements JSON dans `metrics_nab` / `metrics_smd`.",
        "Kafka": "Transporte les topics `metrics_*` vers Flume et Spark Streaming, puis `predictions_*` vers Flume.",
        "Flume": "Consomme les topics Kafka via `KafkaSource` et écrit dans HBase via `HBase2Sink`.",
        "HBase": "Stocke les métriques et prédictions dans `nab_metrics`, `nab_predictions`, `smd_metrics` et `smd_predictions`.",
        "Spark Streaming": "Consomme `metrics_*`, applique le meilleur modèle entraîné en Batch, et publie les alertes vers Kafka.",
    }
    st.info(stage_details[stage])

    c_tk1, c_tk2 = st.columns(2)
    with c_tk1:
        section("Topics Kafka")
        topics = cached_kafka_topics()
        if topics:
            st.dataframe(pd.DataFrame(topics), hide_index=True, width="stretch")
            smd_t = [t for t in topics if t.get("Topic") == "metrics_smd"]
            if smd_t and str(smd_t[0].get("PartitionCount")) == "1":
                st.warning("⚠️ `metrics_smd` a 1 partition au lieu de 4 (`--alter --topic metrics_smd --partitions 4`).")
        else:
            st.info("Impossible de récupérer les topics Kafka.")
    with c_tk2:
        section("Tables HBase")
        if hbase_ok:
            st.success(f"HBase REST accessible · {len(hbase_tables)} table(s) détectée(s).")
            st.write(", ".join(f"`{t}`" for t in hbase_tables) if hbase_tables else "Aucune table.")
        else:
            st.error(f"HBase REST inaccessible à l'adresse `{url}`.")

    st.markdown("---")
    section("Pilotage Streaming Automatisé")
    c1, c2, c3 = st.columns(3)
    default_mode = "test" if smd else "stream"
    mode_options = ["test", "train", "all"] if smd else ["stream", "train", "all"]
    mode = c1.selectbox("Mode du producteur", mode_options, index=mode_options.index(default_mode))
    delay = c2.slider("Délai entre messages (s)", 0.0, 0.5, 0.05, 0.01)
    limit = c3.number_input("Limite de points par série", min_value=50, value=600, step=100)

    machines = []
    if smd:
        available = be.list_smd_machines("all" if mode == "all" else mode)
        machines = st.multiselect("Machines SMD", available, default=available[:1])

    def _start_producer():
        script = "producteur_smd.py" if smd else "producteur.py"
        cmd = [
            sys.executable, str(be.SIM_DIR / script),
            "--mode", mode, "--delay", str(delay), "--limit", str(int(limit)),
        ]
        if machines:
            cmd += ["--machines", *machines]
        st.session_state.proc = subprocess.Popen(cmd, cwd=str(be.SIM_DIR))

    b0, b1, b2, b3 = st.columns(4)
    if b0.button("⚡ Tout Automatiser (Spark + Flux)", type="primary", width="stretch"):
        if not spark_actif:
            ok_s, msg_s = be.start_spark_streaming(dkey)
            if not ok_s:
                st.error(msg_s)
            else:
                st.toast(msg_s, icon="⚡")
                time.sleep(2)
        if not simulateur_actif():
            _start_producer()
        st.rerun()

    if b1.button("Arrêter Spark" if spark_actif else "Démarrer Spark", width="stretch"):
        action = be.stop_spark_streaming if spark_actif else be.start_spark_streaming
        ok, message = action(dkey)
        if ok:
            st.success(message)
            time.sleep(1)
            st.rerun()
        else:
            st.error(message)

    if b2.button("Arrêter le flux" if simulateur_actif() else "Lancer le flux", width="stretch"):
        if simulateur_actif():
            st.session_state.proc.terminate()
            try:
                st.session_state.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                st.session_state.proc.kill()
            st.success("Producteur arrêté.")
        else:
            try:
                _start_producer()
                st.success("Producteur démarré.")
            except Exception as exc:
                st.error(f"Impossible de démarrer le producteur : {exc}")
        st.rerun()

    if b3.button(f"🧹 Vider {tbl_out}", width="stretch"):
        ok, message = be.truncate_hbase_table(tbl_out)
        if ok:
            st.success(f"Table `{tbl_out}` vidée.")
        else:
            st.error(message)

    st.markdown("---")
    section("Automatisation Traitement Batch (HBase → Spark ML)")

    def entrainer():
        suffix = "_smd" if smd else ""
       
        export_cmd = [
        "docker", "exec", "-w", "/opt/app", "-e", "HBASE_REST_URL=http://hbase-rest:8080",
        "spark-nab", "python3", f"/opt/app/export{suffix}.py",
        ]
        train_cmd = [
            "docker", "exec", "-w", "/opt/app", "spark-nab", "/opt/spark/bin/spark-submit",
            "--driver-memory", "512m", f"/opt/app/train{suffix}.py",
        ]
        st.session_state.logs = ""
        with st.status(f"Pipeline Batch {dkey.upper()} en cours...", expanded=True) as status:
            for title, cmd in [("1/2 Export HBase REST", export_cmd), ("2/2 Entraînement & sélection Spark ML", train_cmd)]:
                st.write(title)
                ok, output = be.run_cmd_capture(cmd, timeout=600)
                st.session_state.logs += f"=== {title} ===\n{output}\n\n"
                if not ok:
                    status.update(label=f"Échec : {title}", state="error")
                    return
                if smd and title.startswith("1/2"):
                    count, anomalies = be.prepare_smd_eval_from_local()
                    st.session_state.logs += f"Préparation évaluation SMD : {count} lignes, {anomalies} anomalies.\n\n"
            status.update(label=f"✅ Entraînement Batch {dkey.upper()} terminé", state="complete")

    if st.button(f"🚀 Lancer le Pipeline Batch Complet ({dkey.upper()})", type="primary"):
        entrainer()

    if st.session_state.logs:
        with st.expander("Journal du dernier entraînement Batch", expanded=True):
            st.code(st.session_state.logs, language="text")
    with st.expander(f"Journal Spark Streaming ({dkey.upper()})"):
        st.code(be.get_spark_log(dkey), language="text")

    st.markdown("---")
    st.markdown("**Accès rapides aux interfaces Docker**")
    st.markdown(
        "[Kafka UI (`:8085`)](http://localhost:8085) · "
        "[HBase Master (`:16010`)](http://localhost:16010) · "
        "[Apache Zeppelin (`:8888`)](http://localhost:8888)"
    )


# ---------------------------------------------------------------------
# Routage des 5 pages
# ---------------------------------------------------------------------
PAGES = {
    "Overview": page_overview,
    "Datasets Explorer": page_datasets,
    "Live Monitoring": page_live,
    "Anomaly Detection": page_anomalies,
    "Pipeline & Infrastructure": page_pipeline,
}

PAGES[page]()
