"""Interface Streamlit : pilotage du simulateur (NAB / SMD) et visualisation HBase en direct."""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

ROOT_DIR = Path(__file__).parent
SIM_DIR = ROOT_DIR / "simulateur"
DEFAULT_HBASE_REST = "http://localhost:8086"

st.set_page_config(
    page_title="Supervision Big Data — NAB & SMD",
    page_icon="📡",
    layout="wide",
)


# ---------------------------------------------------------------------------
# Helpers HBase REST
# ---------------------------------------------------------------------------
def b64e(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def b64d(text: str) -> str:
    return base64.b64decode(text).decode("utf-8", errors="replace")


def check_hbase_rest(base_url: str) -> tuple[bool, list[str]]:
    try:
        r = requests.get(f"{base_url}/", headers={"Accept": "application/json"}, timeout=2)
        if r.status_code == 200:
            tables = [t["name"] for t in r.json().get("table", [])]
            return True, tables
        return False, []
    except Exception:
        return False, []


def scan_hbase_table(
    base_url: str,
    table: str,
    prefix: str = "",
    max_rows: int = 500,
) -> tuple[pd.DataFrame, str | None]:
    """Lit jusqu'à max_rows lignes d'une table HBase via l'API REST Scanner."""
    payload: dict = {"batch": min(max_rows, 500)}
    if prefix:
        payload["startRow"] = b64e(prefix)
        # Borne supérieure lexicographique pour le préfixe
        end_prefix = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        payload["endRow"] = b64e(end_prefix)

    scanner_url = None
    rows_out: list[dict] = []
    try:
        resp = requests.put(
            f"{base_url}/{table}/scanner",
            json=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            timeout=6,
        )
        if resp.status_code not in (200, 201):
            return pd.DataFrame(), f"HBase REST PUT scanner HTTP {resp.status_code}: {resp.text[:200]}"
        scanner_url = resp.headers.get("Location")
        if not scanner_url:
            return pd.DataFrame(), "HBase REST: en-tête Location manquant"

        while len(rows_out) < max_rows:
            batch_resp = requests.get(
                scanner_url,
                headers={"Accept": "application/json"},
                timeout=6,
            )
            if batch_resp.status_code == 204:
                break
            if batch_resp.status_code != 200:
                return pd.DataFrame(rows_out), f"HBase REST GET scanner HTTP {batch_resp.status_code}"
            data = batch_resp.json()
            for row in data.get("Row", []):
                rec = {"rowkey": b64d(row["key"])}
                for cell in row.get("Cell", []):
                    col = b64d(cell["column"]).split(":", 1)[-1]
                    val = b64d(cell["$"])
                    rec[col] = val
                rows_out.append(rec)
                if len(rows_out) >= max_rows:
                    break
    except Exception as exc:
        return pd.DataFrame(rows_out), f"Erreur HBase REST : {exc}"
    finally:
        if scanner_url:
            try:
                requests.delete(scanner_url, timeout=2)
            except Exception:
                pass

    if not rows_out:
        return pd.DataFrame(), None
    return pd.DataFrame(rows_out), None


# ---------------------------------------------------------------------------
# Helpers fichiers locaux & processus
# ---------------------------------------------------------------------------
def list_nab_series(mode: str) -> list[str]:
    dossiers = ["train", "stream"] if mode == "all" else [mode]
    files = []
    for d in dossiers:
        p = SIM_DIR / "data" / d
        if p.exists():
            files.extend(sorted(f.stem for f in p.glob("*.csv")))
    return files


def list_smd_machines(mode: str) -> list[str]:
    dossiers = ["train", "test"] if mode == "all" else [mode]
    machines = set()
    for d in dossiers:
        p = SIM_DIR / "data_smd" / d
        if p.exists():
            machines.update(f.stem for f in p.glob("*.txt"))
    return sorted(machines)


def stop_process(key: str):
    proc = st.session_state.get(key)
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
    st.session_state[key] = None


# ---------------------------------------------------------------------------
# Initialisation session_state
# ---------------------------------------------------------------------------
for k in ("proc_prod", "proc_pred"):
    if k not in st.session_state:
        st.session_state[k] = None

# ---------------------------------------------------------------------------
# En-tête
# ---------------------------------------------------------------------------
st.title("📡 Supervision Streaming — NAB & SMD")
st.caption("Architecture Kafka → Flume → HBase (+ Spark Streaming / Zeppelin) — Pilotage & Visualisation")

dataset = st.radio(
    "Jeu de données actif :",
    ["NAB (CPU AWS CloudWatch)", "SMD (Server Machine Dataset — 28 machines × 38 métriques)"],
    horizontal=True,
)
is_smd = dataset.startswith("SMD")

# ---------------------------------------------------------------------------
# Barre latérale : Pilotage du simulateur et connexion HBase
# ---------------------------------------------------------------------------
with st.sidebar:
    st.header("⚙️ Configuration")
    hbase_url = st.text_input("URL HBase REST", value=DEFAULT_HBASE_REST)
    hbase_ok, hbase_tables = check_hbase_rest(hbase_url)
    if hbase_ok:
        st.success(f"HBase REST connecté ({len(hbase_tables)} tables)")
    else:
        st.error("HBase REST inaccessible (vérifiez `docker compose up -d`)")

    st.divider()
    st.header("🚀 Pilotage du simulateur")

    if not is_smd:
        mode = st.selectbox("Mode NAB", ["stream", "train", "all"], index=0)
        series_list = list_nab_series(mode)
        selected_series = st.selectbox(
            "Série à visualiser",
            series_list if series_list else ["ec2_cpu_utilization_fe7f93"],
        )
        selected_machines = []
    else:
        mode = st.selectbox("Mode SMD", ["test", "train", "all"], index=0)
        machines_list = list_smd_machines(mode)
        if not machines_list:
            st.warning("Dataset SMD non téléchargé dans `simulateur/data_smd/`.")
            col_dl1, col_dl2 = st.columns(2)
            if col_dl1.button("📥 Télécharger 3 machines"):
                with st.spinner("Téléchargement de 3 machines SMD..."):
                    subprocess.run(
                        [sys.executable, str(SIM_DIR / "download_smd.py"), "--sample", "3"],
                        check=False,
                    )
                st.rerun()
            if col_dl2.button("📥 Tout (28 machines)"):
                with st.spinner("Téléchargement des 28 machines SMD..."):
                    subprocess.run(
                        [sys.executable, str(SIM_DIR / "download_smd.py")],
                        check=False,
                    )
                st.rerun()
            selected_machines = []
            selected_series = "machine-1-1"
        else:
            selected_machines = st.multiselect(
                "Machines à rejouer (vide = toutes)",
                machines_list,
                default=[machines_list[0]],
            )
            selected_series = st.selectbox(
                "Machine à visualiser dans HBase",
                selected_machines if selected_machines else machines_list,
            )

    delay = st.slider("Délai entre messages (s)", 0.0, 1.0, 0.05, 0.01)
    limit = st.number_input("Limite de points par série (0 = tout)", min_value=0, value=500, step=100)
    with_stub_pred = st.checkbox(
        "Lancer aussi le bouchon de prédictions (test)",
        value=False,
        help="Publie des prédictions de test dans predictions_nab / predictions_smd si Spark Streaming n'est pas lancé.",
    )

    col_start, col_stop = st.columns(2)
    prod_running = st.session_state["proc_prod"] is not None and st.session_state["proc_prod"].poll() is None

    if col_start.button("▶️ Démarrer", disabled=prod_running, use_container_width=True):
        if not is_smd:
            cmd = [
                sys.executable,
                str(SIM_DIR / "producteur.py"),
                "--mode", mode,
                "--delay", str(delay),
                "--limit", str(limit),
            ]
            st.session_state["proc_prod"] = subprocess.Popen(cmd, cwd=str(SIM_DIR))
            if with_stub_pred:
                cmd_pred = [
                    sys.executable,
                    str(SIM_DIR / "predictions_test.py"),
                    "--delay", str(delay),
                    "--limit", str(limit),
                ]
                st.session_state["proc_pred"] = subprocess.Popen(cmd_pred, cwd=str(SIM_DIR))
        else:
            cmd = [
                sys.executable,
                str(SIM_DIR / "producteur_smd.py"),
                "--mode", mode,
                "--delay", str(delay),
                "--limit", str(limit),
            ]
            if selected_machines:
                cmd.extend(["--machines", *selected_machines])
            st.session_state["proc_prod"] = subprocess.Popen(cmd, cwd=str(SIM_DIR))
            if with_stub_pred:
                cmd_pred = [
                    sys.executable,
                    str(SIM_DIR / "predictions_test_smd.py"),
                    "--delay", str(delay),
                    "--limit", str(limit),
                ]
                if selected_machines:
                    cmd_pred.extend(["--machines", *selected_machines])
                st.session_state["proc_pred"] = subprocess.Popen(cmd_pred, cwd=str(SIM_DIR))
        st.rerun()

    if col_stop.button("⏹️ Arrêter", disabled=not prod_running, use_container_width=True):
        stop_process("proc_prod")
        stop_process("proc_pred")
        st.rerun()

    if prod_running:
        st.info("🟢 Simulateur en cours d'exécution...")
    else:
        st.caption("⚪ Simulateur à l'arrêt")

    st.divider()
    auto_refresh = st.checkbox("🔄 Rafraîchissement auto", value=prod_running)
    refresh_sec = st.slider("Intervalle (s)", 1, 10, 2)
    max_scan_rows = st.slider("Fenêtre HBase (lignes)", 100, 2000, 500, 100)
    if st.button("🔄 Rafraîchir maintenant", use_container_width=True):
        st.rerun()

# ---------------------------------------------------------------------------
# Corps principal : Lecture HBase et graphiques
# ---------------------------------------------------------------------------
metrics_table = "smd_metrics" if is_smd else "nab_metrics"
preds_table = "smd_predictions" if is_smd else "nab_predictions"
topic_in = "metrics_smd" if is_smd else "metrics_nab"
topic_out = "predictions_smd" if is_smd else "predictions_nab"

st.markdown(
    f"**Flux actif :** Simulateur → Kafka `{topic_in}` → Flume → HBase `{metrics_table}` "
    f"| Prédictions : Kafka `{topic_out}` → Flume → HBase `{preds_table}`"
)

df_metrics = pd.DataFrame()
df_preds = pd.DataFrame()

if hbase_ok:
    prefix = f"{selected_series}#" if selected_series else ""
    df_metrics, err_m = scan_hbase_table(hbase_url, metrics_table, prefix=prefix, max_rows=max_scan_rows)
    if err_m:
        st.warning(f"Lecture `{metrics_table}` : {err_m}")
    df_preds, err_p = scan_hbase_table(hbase_url, preds_table, prefix=prefix, max_rows=max_scan_rows)
    if err_p:
        st.warning(f"Lecture `{preds_table}` : {err_p}")

# Préparation des données
if not df_metrics.empty:
    df_metrics = df_metrics.sort_values("rowkey").reset_index(drop=True)
    if "label" in df_metrics.columns:
        df_metrics["label"] = pd.to_numeric(df_metrics["label"], errors="coerce").fillna(0).astype(int)
    else:
        df_metrics["label"] = 0

    if not is_smd and "value" in df_metrics.columns:
        df_metrics["value"] = pd.to_numeric(df_metrics["value"], errors="coerce")
        df_metrics["x_axis"] = df_metrics["rowkey"].str.split("#", n=1).str[-1]
    elif is_smd:
        for i in range(38):
            col_name = f"m{i}"
            if col_name in df_metrics.columns:
                df_metrics[col_name] = pd.to_numeric(df_metrics[col_name], errors="coerce")
        df_metrics["x_axis"] = df_metrics["rowkey"].str.split("#", n=1).str[-1]

if not df_preds.empty:
    for c in ("prediction", "label"):
        if c in df_preds.columns:
            df_preds[c] = pd.to_numeric(df_preds[c], errors="coerce").fillna(0).astype(int)
    if "score" in df_preds.columns:
        df_preds["score"] = pd.to_numeric(df_preds["score"], errors="coerce")

# KPIs
k1, k2, k3, k4 = st.columns(4)
k1.metric("Série / Machine", selected_series or "—")
k2.metric("Points dans HBase (fenêtre)", len(df_metrics))
nb_anom = int(df_metrics["label"].sum()) if not df_metrics.empty else 0
k3.metric("Anomalies réelles (label=1)", nb_anom)
nb_pred = int(df_preds["prediction"].sum()) if (not df_preds.empty and "prediction" in df_preds.columns) else 0
k4.metric("Alertes prédites (pred=1)", nb_pred)

if df_metrics.empty:
    st.info(
        f"Aucune donnée trouvée dans `{metrics_table}` pour `{selected_series}`. "
        "Démarrez le simulateur dans la barre latérale ou vérifiez que Flume et les tables HBase sont créés."
    )
else:
    if not is_smd:
        y_col = "value"
        y_label = "Utilisation CPU (%)"
    else:
        metric_cols = [f"m{i}" for i in range(38) if f"m{i}" in df_metrics.columns]
        y_col = st.selectbox("Métrique SMD à afficher (m0..m37)", metric_cols, index=0)
        y_label = f"Métrique {y_col}"

    # Fusion optionnelle avec les prédictions sur rowkey
    df_plot = df_metrics.copy()
    if not df_preds.empty and "rowkey" in df_preds.columns and "prediction" in df_preds.columns:
        df_plot = df_plot.merge(df_preds[["rowkey", "prediction", "score"]], on="rowkey", how="left")

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=df_plot["x_axis"],
            y=df_plot[y_col],
            mode="lines",
            name=y_label,
            line=dict(color="#1f77b4", width=2),
        )
    )

    anom_df = df_plot[df_plot["label"] == 1]
    if not anom_df.empty:
        fig.add_trace(
            go.Scatter(
                x=anom_df["x_axis"],
                y=anom_df[y_col],
                mode="markers",
                name="Anomalie réelle (label=1)",
                marker=dict(color="red", size=8, symbol="circle"),
            )
        )

    if "prediction" in df_plot.columns:
        pred_df = df_plot[df_plot["prediction"] == 1]
        if not pred_df.empty:
            fig.add_trace(
                go.Scatter(
                    x=pred_df["x_axis"],
                    y=pred_df[y_col],
                    mode="markers",
                    name="Alerte prédite (pred=1)",
                    marker=dict(color="orange", size=10, symbol="diamond-open", line=dict(width=2)),
                )
            )

    fig.update_layout(
        title=f"Flux temps réel HBase — {selected_series} ({y_col})",
        xaxis_title="Timestamp / Step",
        yaxis_title=y_label,
        height=430,
        margin=dict(l=20, r=20, t=45, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    st.plotly_chart(fig, use_container_width=True)

    if is_smd:
        with st.expander("📊 Vue multi-métriques SMD (38 variables)"):
            available_m = [f"m{i}" for i in range(38) if f"m{i}" in df_metrics.columns]
            selected_multi = st.multiselect("Comparer plusieurs métriques", available_m, default=available_m[:4])
            if selected_multi:
                st.line_chart(df_metrics.set_index("x_axis")[selected_multi])

    with st.expander("🧾 Aperçu des dernières lignes HBase"):
        st.dataframe(df_plot.tail(25), use_container_width=True)

if auto_refresh:
    time.sleep(refresh_sec)
    st.rerun()
