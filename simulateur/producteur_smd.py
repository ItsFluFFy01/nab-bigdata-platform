"""Simulateur de serveurs SMD : rejoue le Server Machine Dataset dans Kafka (metrics_smd).

Chaque machine (machine-1-1 .. machine-3-11) possède 38 métriques (m0..m37).
En mode 'test', les labels réels (0 ou 1) sont lus depuis data_smd/test_label/.
En mode 'train', le label vaut 0 (données normales d'entraînement).
"""
import argparse
import concurrent.futures
import json
import threading
import time
from pathlib import Path

DATA_DIR = Path(__file__).parent / "data_smd"
NUM_METRICS = 38


def lire_machine(txt_path: Path, mode: str):
    """Génère les événements d'une machine SMD ligne par ligne."""
    machine = txt_path.stem
    label_path = DATA_DIR / "test_label" / txt_path.name if mode == "test" else None
    label_file = label_path.open(encoding="utf-8") if (label_path and label_path.exists()) else None

    try:
        with txt_path.open(encoding="utf-8") as f:
            for step, ligne in enumerate(f):
                valeurs = ligne.strip().split(",")
                if len(valeurs) < NUM_METRICS:
                    continue
                label = 0
                if label_file is not None:
                    lbl_line = label_file.readline()
                    if lbl_line:
                        label = int(float(lbl_line.strip()))

                event = {
                    "rowkey": f"{machine}#{step:06d}",
                    "machine": machine,
                    "step": step,
                }
                for idx in range(NUM_METRICS):
                    event[f"m{idx}"] = float(valeurs[idx])
                event["label"] = label
                yield event
    finally:
        if label_file is not None:
            label_file.close()


def rejouer(txt_path: Path, mode: str, envoyer, delai: float, limite: int, compteur: list[int], verrou: threading.Lock):
    for i, event in enumerate(lire_machine(txt_path, mode)):
        if limite and i >= limite:
            break
        envoyer(event)
        with verrou:
            compteur[0] += 1
        if delai:
            time.sleep(delai)


def main():
    p = argparse.ArgumentParser(description="Producteur Kafka pour le dataset SMD (38 métriques).")
    p.add_argument("--mode", choices=["train", "test", "all"], default="test",
                   help="train = historique normal, test = flux annoté d'anomalies")
    p.add_argument("--machines", nargs="+", default=None,
                   help="Filtrer sur certaines machines (ex: machine-1-1 machine-1-2)")
    p.add_argument("--delay", type=float, default=0.1, help="Pause (s) entre deux points d'une machine")
    p.add_argument("--limit", type=int, default=0, help="Max de points par machine (0 = tout)")
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="metrics_smd")
    p.add_argument("--dry-run", action="store_true", help="Affiche au lieu d'envoyer dans Kafka")
    args = p.parse_args()

    dossiers = ["train", "test"] if args.mode == "all" else [args.mode]
    taches = []
    for d in dossiers:
        for f in sorted((DATA_DIR / d).glob("*.txt")):
            if args.machines and f.stem not in args.machines:
                continue
            taches.append((f, d))

    if not taches:
        print(f"Aucun fichier SMD trouvé dans {DATA_DIR} pour mode={args.mode}. Lancez download_smd.py d'abord.")
        return

    print(f"{len(taches)} série(s) SMD à rejouer vers '{args.topic}'")

    if args.dry_run:
        def envoyer(event):
            print(json.dumps(event))
        producer = None
        erreurs = [0]
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda e: json.dumps(e).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            compression_type="gzip",
            linger_ms=20,
            batch_size=65536,
            retries=5,
            request_timeout_ms=60000,
            delivery_timeout_ms=120000,
            max_block_ms=120000,
        )
        erreurs = [0]
        err_lock = threading.Lock()
        envoyes = [0]

        def on_err(_exc):
            with err_lock:
                erreurs[0] += 1

        def envoyer(event):
            producer.send(args.topic, key=event["machine"], value=event).add_errback(on_err)
            with err_lock:
                envoyes[0] += 1
                do_flush = (args.delay == 0 and envoyes[0] % 10000 == 0)
            if do_flush:
                producer.flush()

    compteur, verrou = [0], threading.Lock()
    debut = time.time()
    max_workers = 4 if args.delay == 0 else len(taches)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [
            pool.submit(rejouer, f, d, envoyer, args.delay, args.limit, compteur, verrou)
            for f, d in taches
        ]
        for fut in concurrent.futures.as_completed(futures):
            fut.result()
    if producer:
        producer.flush()

    duree = max(time.time() - debut, 1e-9)
    print(f"Terminé : {compteur[0]} messages en {duree:.1f} s ({compteur[0] / duree:.0f} msg/s), erreurs={erreurs[0]}")


if __name__ == "__main__":
    main()
