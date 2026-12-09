"""Simulateur de serveurs : rejoue des séries NAB dans le topic Kafka metrics_nab.

Chaque fichier CSV (timestamp,value) devient un "serveur" identifié par series_id.
Le champ label vaut 1 si le point tombe dans une fenêtre d'anomalie NAB, sinon 0.
"""
import argparse
import json
import threading
import time
from datetime import datetime
from pathlib import Path

DATA_DIR = Path(__file__).parent / "data"
FMT = "%Y-%m-%d %H:%M:%S"


def charger_fenetres():
    """Retourne {nom_fichier.csv: [(debut, fin), ...]} depuis combined_windows.json."""
    brut = json.loads((DATA_DIR / "combined_windows.json").read_text(encoding="utf-8"))
    fenetres = {}
    for chemin, liste in brut.items():
        nom = chemin.split("/")[-1]
        fenetres[nom] = [
            (datetime.strptime(d[:19], FMT), datetime.strptime(f[:19], FMT))
            for d, f in liste
        ]
    return fenetres


def lire_serie(csv_path, fenetres):
    """Génère les événements d'un fichier, label calculé à partir des fenêtres."""
    series_id = csv_path.stem
    plages = fenetres.get(csv_path.name, [])
    with csv_path.open(encoding="utf-8") as f:
        next(f)  # en-tête timestamp,value
        for ligne in f:
            ts, valeur = ligne.strip().split(",")
            instant = datetime.strptime(ts[:19], FMT)
            label = int(any(debut <= instant <= fin for debut, fin in plages))
            yield {
                "rowkey": f"{series_id}#{instant.strftime(FMT)}",
                "series_id": series_id,
                "timestamp": instant.strftime(FMT),
                "value": float(valeur),
                "label": label,
            }


def rejouer(csv_path, fenetres, envoyer, delai, limite, compteur, verrou):
    for i, event in enumerate(lire_serie(csv_path, fenetres)):
        if limite and i >= limite:
            break
        envoyer(event)
        with verrou:
            compteur[0] += 1
        if delai:
            time.sleep(delai)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["train", "stream", "all"], default="train",
                   help="train = historique, stream = séries réservées au temps réel")
    p.add_argument("--delay", type=float, default=0.1, help="pause (s) entre deux messages d'une série")
    p.add_argument("--limit", type=int, default=0, help="max de points par série (0 = tout)")
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="metrics_nab")
    p.add_argument("--dry-run", action="store_true", help="affiche au lieu d'envoyer")
    args = p.parse_args()

    dossiers = ["train", "stream"] if args.mode == "all" else [args.mode]
    fichiers = sorted(f for d in dossiers for f in (DATA_DIR / d).glob("*.csv"))
    fenetres = charger_fenetres()
    print(f"{len(fichiers)} série(s) à rejouer vers '{args.topic}'")

    if args.dry_run:
        def envoyer(event):
            print(json.dumps(event))
        producer = None
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda e: json.dumps(e).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            linger_ms=5,
        )

        def envoyer(event):
            producer.send(args.topic, key=event["series_id"], value=event)

    compteur, verrou = [0], threading.Lock()
    debut = time.time()
    threads = [
        threading.Thread(target=rejouer,
                         args=(f, fenetres, envoyer, args.delay, args.limit, compteur, verrou))
        for f in fichiers
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if producer:
        producer.flush()

    duree = max(time.time() - debut, 1e-9)
    print(f"Terminé : {compteur[0]} messages en {duree:.1f} s ({compteur[0] / duree:.0f} msg/s)")


if __name__ == "__main__":
    main()