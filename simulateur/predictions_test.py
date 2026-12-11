"""BOUCHON DE TEST : publie de fausses prédictions dans le topic predictions_nab.

Sert uniquement à vérifier la chaîne d'affichage (Kafka -> Flume -> HBase -> Zeppelin) avant que
le vrai modèle Spark soit prêt. Ce n'est PAS le modèle du projet : le score est l'écart (en écarts-types)
entre la valeur et la moyenne des 48 derniers points. Ne jamais présenter ces résultats comme ceux du modèle.
"""
import argparse
import json
import threading
import time
from collections import deque
from statistics import mean, pstdev

from producteur import DATA_DIR, charger_fenetres, lire_serie

FENETRE = 48   # nombre de points d'historique glissant
SEUIL = 2.5    # score au-dessus duquel on lève une alerte


def predire(events):
    """Ajoute 'score' et 'prediction' à chaque événement de la série."""
    passe = deque(maxlen=FENETRE)
    for e in events:
        if len(passe) >= 12:
            m, s = mean(passe), pstdev(passe) or 1e-6
            score = abs(e["value"] - m) / s
        else:
            score = 0.0
        passe.append(e["value"])
        yield {**e, "score": round(score, 3), "prediction": int(score > SEUIL)}


def rejouer(csv_path, fenetres, envoyer, delai, limite):
    for i, event in enumerate(predire(lire_serie(csv_path, fenetres))):
        if limite and i >= limite:
            break
        envoyer(event)
        if delai:
            time.sleep(delai)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--delay", type=float, default=0.05)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--bootstrap", default="localhost:29092")
    p.add_argument("--topic", default="predictions_nab")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    fichiers = sorted((DATA_DIR / "stream").glob("*.csv"))
    fenetres = charger_fenetres()
    print("%d série(s) de streaming -> '%s' (FAUSSES prédictions, test uniquement)" % (len(fichiers), args.topic))

    if args.dry_run:
        producer = None
        envoyer = lambda e: print(json.dumps(e))
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=5,
                                 value_serializer=lambda e: json.dumps(e).encode("utf-8"),
                                 key_serializer=lambda k: k.encode("utf-8"))
        envoyer = lambda e: producer.send(args.topic, key=e["series_id"], value=e)

    threads = [threading.Thread(target=rejouer, args=(f, fenetres, envoyer, args.delay, args.limit)) for f in fichiers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if producer:
        producer.flush()
    print("Terminé.")


if __name__ == "__main__":
    main()