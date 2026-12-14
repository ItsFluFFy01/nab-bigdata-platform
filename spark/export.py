import base64
import os
from pathlib import Path
import pandas as pd
import requests

URL = os.getenv("HBASE_REST_URL", "http://localhost:8086")
JSON = {"Accept": "application/json"}
STREAM = {"ec2_cpu_utilization_53ea38", "ec2_cpu_utilization_fe7f93"}


def d(texte):
    return base64.b64decode(texte).decode()


r = requests.put(f"{URL}/nab_metrics/scanner", json={"batch": 1000}, headers=JSON, timeout=30)
r.raise_for_status()
scanner = r.headers["Location"]

lignes = {}
while True:
    r = requests.get(scanner, headers=JSON, timeout=60)
    if r.status_code == 204:          # fin de la table
        break
    r.raise_for_status()
    for row in r.json()["Row"]:
        cle = d(row["key"])
        rec = lignes.setdefault(cle, {"rowkey": cle})
        for cell in row["Cell"]:
            rec[d(cell["column"]).split(":")[1]] = d(cell["$"])
requests.delete(scanner, timeout=10)

df = pd.DataFrame(lignes.values())
df[["series_id", "timestamp"]] = df["rowkey"].str.split("#", expand=True)
df["value"] = df["value"].astype(float)
df["label"] = df["label"].astype(int)
df = df[~df["series_id"].isin(STREAM)].sort_values(["series_id", "timestamp"])

sortie = Path(__file__).parent / "data"
sortie.mkdir(exist_ok=True)
df.to_csv(sortie / "historique.csv", index=False)
print(len(df), "lignes,", df["series_id"].nunique(), "séries")