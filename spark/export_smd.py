import argparse
import base64
import os
from pathlib import Path
import pandas as pd
import requests

URL = os.environ.get("HBASE_REST_URL", "http://localhost:8086")
JSON_HDR = {"Accept": "application/json"}
APP_DIR = Path(__file__).resolve().parent


def b64e(texte: str) -> str:
    return base64.b64encode(texte.encode("utf-8")).decode("ascii")


def b64d(texte: str) -> str:
    return base64.b64decode(texte).decode("utf-8", errors="replace")


def scan_smd_hbase(machines=None, max_rows=300000):
    """Extrait les métriques SMD depuis HBase REST (smd_metrics)."""
    lignes = {}
    if machines:
        ranges = [(f"{m}#", f"{m}$") for m in machines]
    else:
        ranges = [(None, None)]

    for start_row, end_row in ranges:
        payload = {"batch": 2000}
        if start_row:
            payload["startRow"] = b64e(start_row)
            payload["endRow"] = b64e(end_row)
        r = requests.put(
            f"{URL}/smd_metrics/scanner",
            json=payload,
            headers={"Content-Type": "application/json", **JSON_HDR},
            timeout=30,
        )
        r.raise_for_status()
        scanner = r.headers["Location"]
        try:
            while True:
                resp = requests.get(scanner, headers=JSON_HDR, timeout=60)
                if resp.status_code == 204:
                    break
                resp.raise_for_status()
                for row in resp.json().get("Row", []):
                    cle = b64d(row["key"])
                    rec = lignes.setdefault(cle, {"rowkey": cle})
                    for cell in row.get("Cell", []):
                        col = b64d(cell["column"]).split(":", 1)[1]
                        rec[col] = b64d(cell["$"])
                if max_rows and len(lignes) >= max_rows:
                    break
        finally:
            try:
                requests.delete(scanner, timeout=10)
            except Exception:
                pass
        if max_rows and len(lignes) >= max_rows:
            break

    if not lignes:
        return pd.DataFrame()

    df = pd.DataFrame(lignes.values())
    parts = df["rowkey"].str.split("#", n=1, expand=True)
    df["machine"] = parts[0]
    df["step"] = pd.to_numeric(parts[1], errors="coerce").fillna(0).astype(int)
    for i in range(38):
        col = f"m{i}"
        df[col] = pd.to_numeric(df.get(col, 0.0), errors="coerce").fillna(0.0)
    df["label"] = pd.to_numeric(df.get("label", 0), errors="coerce").fillna(0).astype(int)
    cols = ["rowkey", "machine", "step"] + [f"m{i}" for i in range(38)] + ["label"]
    return df[cols].sort_values(["machine", "step"]).reset_index(drop=True)


def main():
    p = argparse.ArgumentParser(description="Exporte smd_metrics depuis HBase REST vers spark/data/smd_historique.csv")
    p.add_argument("--machines", nargs="*", default=None, help="Machines à exporter (optionnel)")
    p.add_argument("--max-rows", type=int, default=300000, help="Nombre max de lignes HBase à exporter (0 = tout)")
    args = p.parse_args()

    df = scan_smd_hbase(machines=args.machines or None, max_rows=args.max_rows)
    sortie = APP_DIR / "data"
    sortie.mkdir(parents=True, exist_ok=True)
    out_csv = sortie / "smd_historique.csv"
    df.to_csv(out_csv, index=False)
    if df.empty:
        print("0 lignes exportées depuis smd_metrics.")
    else:
        print(f"{len(df)} lignes exportées, {df['machine'].nunique()} machine(s) -> {out_csv}")


if __name__ == "__main__":
    main()
