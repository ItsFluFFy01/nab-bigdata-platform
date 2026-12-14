"""Backend d'automatisation et d'observabilité pour la plateforme Big Data NAB & SMD."""
import base64
import json
import subprocess
from pathlib import Path

import numpy as np
import pandas as pd
import requests

ROOT_DIR = Path(__file__).resolve().parent
SIM_DIR = ROOT_DIR / "simulateur"
SPARK_DIR = ROOT_DIR / "spark"
DEFAULT_HBASE_REST = "http://localhost:8086"

CONTAINERS_PROJET = [
    ("kafka-nab", "Apache Kafka", "Broker de messages (topics metrics_* & predictions_*)", "9092 / 29092"),
    ("flume-nab", "Apache Flume", "Agent d'ingestion Kafka → HBase (4 pipelines)", "—"),
    ("hbase", "Apache HBase", "Stockage NoSQL orienté colonnes (4 tables)", "16010"),
    ("hbase-rest-nab", "HBase REST", "Passerelle API REST lue par Spark/Zeppelin/Streamlit", "8086"),
    ("spark-nab", "Apache Spark", "Spark ML (Batch) & Spark Structured Streaming", "—"),
    ("kafka-ui-nab", "Kafka UI", "Console web des topics et partitions Kafka", "8085"),
    ("zeppelin-nab", "Apache Zeppelin", "Notebooks d'analyse historique & prédictions", "8888"),
]


# ---------------------------------------------------------------------------
# Helpers Base64 & HBase REST
# ---------------------------------------------------------------------------
def b64e(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def b64d(text: str) -> str:
    return base64.b64decode(text).decode("utf-8", errors="replace")


def check_hbase_rest(base_url: str) -> tuple[bool, list[str]]:
    try:
        r = requests.get(f"{base_url}/", headers={"Accept": "application/json"}, timeout=1.5)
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
    max_rows: int = 1000,
) -> tuple[pd.DataFrame, str | None]:
    """Lit jusqu'à max_rows lignes complètes d'une table HBase via l'API REST Scanner.

    Regroupe par rowkey pour éviter le découpage multi-cellules (crucial pour SMD à 39 colonnes).
    """
    payload: dict = {"batch": 2000}
    if prefix:
        payload["startRow"] = b64e(prefix)
        end_prefix = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        payload["endRow"] = b64e(end_prefix)

    scanner_url = None
    rows_by_key: dict[str, dict] = {}
    try:
        resp = requests.put(
            f"{base_url}/{table}/scanner",
            json=payload,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            timeout=8,
        )
        if resp.status_code not in (200, 201):
            return pd.DataFrame(), f"HBase REST PUT scanner HTTP {resp.status_code}: {resp.text[:200]}"
        scanner_url = resp.headers.get("Location")
        if not scanner_url:
            return pd.DataFrame(), "HBase REST: en-tête Location manquant"

        while len(rows_by_key) < max_rows:
            batch_resp = requests.get(
                scanner_url,
                headers={"Accept": "application/json"},
                timeout=10,
            )
            if batch_resp.status_code == 204:
                break
            if batch_resp.status_code != 200:
                break
            data = batch_resp.json()
            for row in data.get("Row", []):
                rk = b64d(row["key"])
                if rk not in rows_by_key and len(rows_by_key) >= max_rows:
                    break
                rec = rows_by_key.setdefault(rk, {"rowkey": rk})
                for cell in row.get("Cell", []):
                    col = b64d(cell["column"]).split(":", 1)[-1]
                    rec[col] = b64d(cell["$"])
    except Exception as exc:
        if not rows_by_key:
            return pd.DataFrame(), f"Erreur HBase REST : {exc}"
    finally:
        if scanner_url:
            try:
                requests.delete(scanner_url, timeout=2)
            except Exception:
                pass

    if not rows_by_key:
        return pd.DataFrame(), None
    return pd.DataFrame(rows_by_key.values()), None


def probe_table_sample(base_url: str, table: str, limit: int = 50) -> int:
    """Vérifie rapidement la présence de données dans une table HBase (retourne jusqu'à `limit`)."""
    df, _ = scan_hbase_table(base_url, table, max_rows=limit)
    return len(df)


def truncate_hbase_table(table: str) -> tuple[bool, str]:
    """Vide une table HBase via hbase shell dans le conteneur `hbase`."""
    try:
        res = subprocess.run(
            ["docker", "exec", "-i", "hbase", "hbase", "shell", "-n"],
            input=f"truncate '{table}'\n",
            capture_output=True,
            text=True,
            timeout=30,
        )
        ok = res.returncode == 0
        msg = (res.stdout or "") + (res.stderr or "")
        return ok, msg.strip()[-500:]
    except Exception as exc:
        return False, str(exc)


# ---------------------------------------------------------------------------
# Docker & Spark Orchestration
# ---------------------------------------------------------------------------
def get_docker_status() -> list[dict]:
    """Retourne l'état réel des 7 conteneurs du projet."""
    running_map: dict[str, tuple[str, str]] = {}
    try:
        res = subprocess.run(
            ["docker", "ps", "-a", "--format", "{{.Names}}||{{.Status}}||{{.Ports}}"],
            capture_output=True,
            text=True,
            timeout=2.5,
        )
        if res.returncode == 0:
            for line in res.stdout.splitlines():
                parts = line.split("||")
                if len(parts) >= 2:
                    running_map[parts[0].strip()] = (
                        parts[1].strip(),
                        parts[2].strip() if len(parts) > 2 else "",
                    )
    except Exception:
        pass

    out = []
    for cname, label, role, port in CONTAINERS_PROJET:
        status_str, ports_str = running_map.get(cname, ("Introuvable", ""))
        is_up = status_str.lower().startswith("up")
        out.append({
            "container": cname,
            "service": label,
            "role": role,
            "port": port,
            "status": status_str,
            "up": is_up,
            "ports": ports_str,
        })
    return out


def get_kafka_topics_info() -> list[dict]:
    """Liste les topics Kafka du projet et leur nombre de partitions."""
    topics = []
    try:
        res = subprocess.run(
            [
                "docker", "exec", "kafka-nab",
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "kafka:9092",
                "--describe",
            ],
            capture_output=True,
            text=True,
            timeout=4,
        )
        if res.returncode == 0:
            for line in res.stdout.splitlines():
                if line.startswith("Topic:") and "PartitionCount:" in line:
                    tokens = line.replace("\t", " ").split()
                    info = {}
                    for i in range(0, len(tokens) - 1):
                        if tokens[i] in ("Topic:", "PartitionCount:", "ReplicationFactor:"):
                            info[tokens[i].rstrip(":")] = tokens[i + 1]
                    if info.get("Topic") and not info["Topic"].startswith("__"):
                        topics.append(info)
    except Exception:
        pass
    return topics


def get_spark_streaming_status() -> dict[str, bool]:
    """Vérifie si Spark Streaming NAB et/ou SMD tournent dans `spark-nab`."""
    status = {"nab": False, "smd": False}
    try:
        res = subprocess.run(
            ["docker", "exec", "spark-nab", "ps", "-ef"],
            capture_output=True,
            text=True,
            timeout=2,
        )
        if res.returncode == 0:
            txt = res.stdout
            status["nab"] = "streaming.py" in txt and "streaming_smd.py" not in txt or (
                any("streaming.py" in l and "streaming_smd.py" not in l for l in txt.splitlines())
            )
            status["smd"] = "streaming_smd.py" in txt
    except Exception:
        pass
    return status


def start_spark_streaming(dataset_key: str) -> tuple[bool, str]:
    """Démarre Spark Structured Streaming (NAB ou SMD) en arrière-plan dans `spark-nab`."""
    script = "streaming_smd.py" if dataset_key == "smd" else "streaming.py"
    log_path = f"/tmp/spark_{dataset_key}.log"
    model_cfg = (
        SPARK_DIR / "modeles_smd" / "config.json"
        if dataset_key == "smd"
        else SPARK_DIR / "modeles" / "config.json"
    )
    if not model_cfg.exists():
        return False, f"Modèle introuvable ({model_cfg.name}). Lancez d'abord le Pipeline Batch !"

    cmd_inner = (
        f"nohup /opt/spark/bin/spark-submit --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy "
        f"--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 "
        f"/opt/app/{script} > {log_path} 2>&1 < /dev/null &"
    )
    try:
        res = subprocess.run(
            ["docker", "exec", "-d", "-w", "/opt/app", "spark-nab", "bash", "-c", cmd_inner],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if res.returncode == 0:
            return True, f"Spark Streaming ({script}) démarré dans spark-nab."
        return False, res.stderr or "Échec du lancement de Spark Streaming."
    except Exception as exc:
        return False, str(exc)


def stop_spark_streaming(dataset_key: str) -> tuple[bool, str]:
    """Arrête Spark Streaming pour NAB ou SMD dans `spark-nab`."""
    pattern = "streaming_smd.py" if dataset_key == "smd" else "streaming\\.py"
    try:
        subprocess.run(
            ["docker", "exec", "spark-nab", "pkill", "-f", pattern],
            capture_output=True,
            text=True,
            timeout=8,
        )
        return True, f"Spark Streaming ({dataset_key.upper()}) arrêté."
    except Exception as exc:
        return False, str(exc)


def get_spark_log(dataset_key: str, lines: int = 35) -> str:
    """Récupère les dernières lignes de log Spark Streaming dans `spark-nab`."""
    log_path = f"/tmp/spark_{dataset_key}.log"
    try:
        res = subprocess.run(
            ["docker", "exec", "spark-nab", "tail", "-n", str(lines), log_path],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
        return "(Aucun log dédié dans /tmp/spark_*.log — si lancé manuellement hors interface, voir stdout du conteneur.)"
    except Exception as exc:
        return f"Impossible de lire les logs : {exc}"


# ---------------------------------------------------------------------------
# Automatisation Batch (HBase -> Spark ML -> Sélection du meilleur modèle)
# ---------------------------------------------------------------------------
def prepare_smd_eval_from_local(machines: list[str] | None = None, max_per_machine: int = 6000) -> tuple[int, int]:
    """Construit spark/data/smd_eval.csv depuis simulateur/data_smd/test + test_label."""
    test_dir = SIM_DIR / "data_smd" / "test"
    if not test_dir.exists():
        return 0, 0
    files = sorted(test_dir.glob("*.txt"))
    cibles = [f.stem for f in files if f.stem in machines] if machines else [f.stem for f in files[:3]]

    frames = []
    for machine in cibles:
        df_m = load_smd_local_machine(machine, split="test", max_rows=max_per_machine)
        if df_m.empty:
            continue
        df_m["machine"] = machine
        df_m["rowkey"] = df_m["step"].map(lambda s: f"{machine}#{s:06d}")
        frames.append(df_m)

    if not frames:
        return 0, 0
    df = pd.concat(frames, ignore_index=True)
    cols = ["rowkey", "machine", "step"] + [f"m{i}" for i in range(38)] + ["label"]
    df = df[cols]
    out_dir = SPARK_DIR / "data"
    out_dir.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_dir / "smd_eval.csv", index=False)
    return len(df), int(df["label"].sum())


def run_cmd_capture(cmd: list[str], cwd: Path | None = None, timeout: int = 300) -> tuple[bool, str]:
    try:
        res = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        out = ((res.stdout or "") + "\n" + (res.stderr or "")).strip()
        return res.returncode == 0, out
    except Exception as exc:
        return False, str(exc)


def load_batch_artifacts(dataset_key: str) -> tuple[pd.DataFrame, dict]:
    """Charge comparaison.csv et config.json pour NAB ou SMD."""
    mdir = SPARK_DIR / ("modeles_smd" if dataset_key == "smd" else "modeles")
    comp_path = mdir / "comparaison.csv"
    cfg_path = mdir / "config.json"
    df_comp = pd.read_csv(comp_path) if comp_path.exists() else pd.DataFrame()
    cfg = json.loads(cfg_path.read_text(encoding="utf-8")) if cfg_path.exists() else {}
    return df_comp, cfg


# ---------------------------------------------------------------------------
# Explorateur des deux datasets (NAB & SMD)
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


def load_nab_local_overview() -> pd.DataFrame:
    """Statistiques descriptives sur toutes les séries NAB locales."""
    win_file = SIM_DIR / "data" / "combined_windows.json"
    fenetres = {}
    if win_file.exists():
        raw = json.loads(win_file.read_text(encoding="utf-8"))
        for k, v in raw.items():
            fenetres[k.split("/")[-1]] = v

    rows = []
    for split in ("train", "stream"):
        folder = SIM_DIR / "data" / split
        if not folder.exists():
            continue
        for csv_p in sorted(folder.glob("*.csv")):
            df = pd.read_csv(csv_p)
            plages = fenetres.get(csv_p.name, [])
            ts = pd.to_datetime(df["timestamp"])
            anom = pd.Series(False, index=df.index)
            for d, f in plages:
                anom |= (ts >= pd.to_datetime(d[:19])) & (ts <= pd.to_datetime(f[:19]))
            rows.append({
                "Série": csv_p.stem,
                "Rôle": "Batch (Train)" if split == "train" else "Streaming (Test)",
                "Points": len(df),
                "Fenêtres d'anomalies": len(plages),
                "Points anormaux": int(anom.sum()),
                "Taux (%)": round(100.0 * anom.sum() / max(len(df), 1), 2),
                "Moyenne CPU": round(float(df["value"].mean()), 2),
                "Max CPU": round(float(df["value"].max()), 2),
            })
    return pd.DataFrame(rows)


def load_nab_local_series(series_name: str) -> pd.DataFrame:
    """Charge une série NAB locale avec ses labels d'anomalies."""
    for split in ("train", "stream"):
        p = SIM_DIR / "data" / split / f"{series_name}.csv"
        if p.exists():
            df = pd.read_csv(p)
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            win_file = SIM_DIR / "data" / "combined_windows.json"
            df["label"] = 0
            if win_file.exists():
                raw = json.loads(win_file.read_text(encoding="utf-8"))
                for k, plages in raw.items():
                    if k.split("/")[-1] == p.name:
                        for d, f in plages:
                            mask = (df["timestamp"] >= pd.to_datetime(d[:19])) & (
                                df["timestamp"] <= pd.to_datetime(f[:19])
                            )
                            df.loc[mask, "label"] = 1
            return df
    return pd.DataFrame()


def load_smd_local_overview(max_machines: int = 10) -> pd.DataFrame:
    """Résumé descriptif d'un échantillon de machines SMD (train + test)."""
    machines = list_smd_machines("test")[:max_machines]
    rows = []
    for m in machines:
        p_tr = SIM_DIR / "data_smd" / "train" / f"{m}.txt"
        p_te = SIM_DIR / "data_smd" / "test" / f"{m}.txt"
        p_lb = SIM_DIR / "data_smd" / "test_label" / f"{m}.txt"
        n_tr = sum(1 for _ in p_tr.open(encoding="utf-8")) if p_tr.exists() else 0
        n_te = sum(1 for _ in p_te.open(encoding="utf-8")) if p_te.exists() else 0
        anom = 0
        if p_lb.exists():
            with p_lb.open(encoding="utf-8") as fl:
                anom = sum(int(float(line.strip() or 0)) for line in fl)
        rows.append({
            "Machine": m,
            "Points Train (normal)": n_tr,
            "Points Test": n_te,
            "Métriques": 38,
            "Anomalies Test": anom,
            "Taux anomalie (%)": round(100.0 * anom / max(n_te, 1), 2),
        })
    return pd.DataFrame(rows)


def load_smd_local_machine(machine: str, split: str = "test", max_rows: int = 4000) -> pd.DataFrame:
    """Charge localement les 38 métriques et labels d'une machine SMD pour exploration."""
    txt_p = SIM_DIR / "data_smd" / split / f"{machine}.txt"
    if not txt_p.exists():
        return pd.DataFrame()
    df = pd.read_csv(txt_p, header=None, nrows=max_rows)
    df.columns = [f"m{i}" for i in range(df.shape[1])]
    df["step"] = np.arange(len(df))
    lbl_p = SIM_DIR / "data_smd" / "test_label" / f"{machine}.txt"
    if split == "test" and lbl_p.exists():
        lbls = pd.read_csv(lbl_p, header=None, nrows=max_rows)[0].astype(int)
        df["label"] = lbls
    else:
        df["label"] = 0
    return df
