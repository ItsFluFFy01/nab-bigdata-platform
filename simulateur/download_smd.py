"""Télécharge le dataset SMD (Server Machine Dataset) depuis GitHub.

Source officielle : https://github.com/NetManAIOps/OmniAnomaly/tree/master/ServerMachineDataset
28 machines, 38 métriques par machine (~708k lignes train + ~708k lignes test).
"""
import argparse
import concurrent.futures
import urllib.request
from pathlib import Path

BASE_URL = "https://raw.githubusercontent.com/NetManAIOps/OmniAnomaly/master/ServerMachineDataset"
DATA_DIR = Path(__file__).parent / "data_smd"

MACHINES = (
    [f"machine-1-{i}" for i in range(1, 9)]
    + [f"machine-2-{i}" for i in range(1, 10)]
    + [f"machine-3-{i}" for i in range(1, 12)]
)


def telecharger_fichier(url: str, dest: Path, force: bool = False) -> tuple[str, bool, str]:
    if dest.exists() and not force and dest.stat().st_size > 0:
        return (dest.name, True, "déjà présent")
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        urllib.request.urlretrieve(url, dest)
        return (dest.name, True, f"{dest.stat().st_size // 1024} Ko")
    except Exception as exc:
        return (dest.name, False, str(exc))


def download_smd(machines: list[str] | None = None, force: bool = False, workers: int = 8) -> tuple[int, int]:
    cibles = machines or MACHINES
    taches = []
    for m in cibles:
        for dossier in ("train", "test", "test_label"):
            url = f"{BASE_URL}/{dossier}/{m}.txt"
            dest = DATA_DIR / dossier / f"{m}.txt"
            taches.append((url, dest))

    ok, err = 0, 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(telecharger_fichier, url, dest, force) for url, dest in taches]
        for fut in concurrent.futures.as_completed(futures):
            nom, succes, info = fut.result()
            if succes:
                ok += 1
            else:
                err += 1
                print(f"[ERREUR] {nom}: {info}")
    return ok, err


def main():
    p = argparse.ArgumentParser(description="Télécharge le dataset SMD dans simulateur/data_smd/")
    p.add_argument("--machines", nargs="+", help="Liste de machines (ex: machine-1-1 machine-1-2)")
    p.add_argument("--sample", type=int, default=0, help="Télécharger seulement les N premières machines")
    p.add_argument("--force", action="store_true", help="Re-télécharger même si déjà présent")
    args = p.parse_args()

    cibles = args.machines
    if not cibles and args.sample > 0:
        cibles = MACHINES[: args.sample]

    nb_m = len(cibles) if cibles else len(MACHINES)
    print(f"Téléchargement SMD pour {nb_m} machine(s) dans {DATA_DIR}...")
    ok, err = download_smd(machines=cibles, force=args.force)
    print(f"Terminé : {ok} fichier(s) OK, {err} erreur(s).")


if __name__ == "__main__":
    main()
