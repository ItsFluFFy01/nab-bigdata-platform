"""BOUCHON DE TEST SMD : publie de fausses prédictions dans le topic predictions_smd.

Sert uniquement à vérifier la chaîne d'affichage (Kafka -> Flume -> HBase -> Streamlit) avant
que le modèle Spark Streaming de la partie B soit branché sur SMD.
"""
import argparse
import json
import threading
import time
from collections import deque
from statistics import mean, pstdev

from producteur_smd import DATA_DIR, lire_machine

FENETRE = 48
SEUIL = 2.5


def predire(events, metric_key: str = "m0"):
    passe = deque(maxlen=FENETRE)
    for e in events:
        val = e[metric_key]
        if len(passe) >= 12:
            m, s = mean(passe), pstdev(passe) or 1e-6
            score = abs(val - m) / s
        else:
            score = 0.0
        passe.append(val)
        yield {
            "rowkey": e["rowkey"],
            "machine": e["machine"],
            "step": e["step"],
            "label": e["label"],
            "prediction": int(score > SEUIL),
            "score": round(score, 3),
        }


def rejouer(txt_path, metric_key, envoyer, delai, limite):
    for i, event in enumerate(predire(lire_machine(txt_path, "test"), metric_key)):
        if limite and i >= limite:
            break
        envoyer(event)
        if delai:
            time.sleep(delai)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--machines", nargs="+", default=None)
    p.add_argument("--metric", default="m0")
    p.add_argument("--delay", type=float, default=0.05)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="predictions_smd")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    fichiers = sorted((DATA_DIR / "test").glob("*.txt"))
    if args.machines:
        fichiers = [f for f in fichiers if f.stem in args.machines]

    print(f"{len(fichiers)} machine(s) SMD -> '{args.topic}' (FAUSSES prédictions, test uniquement)")

    if args.dry_run:
        producer = None
        envoyer = lambda e: print(json.dumps(e))
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            linger_ms=5,
            value_serializer=lambda e: json.dumps(e).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
        )
        envoyer = lambda e: producer.send(args.topic, key=e["machine"], value=e)

    threads = [
        threading.Thread(target=rejouer, args=(f, args.metric, envoyer, args.delay, args.limit))
        for f in fichiers
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if producer:
        producer.flush()
    print("Terminé.")


if __name__ == "__main__":
    main()
