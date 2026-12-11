# Détection d'anomalies en temps réel sur des métriques de serveurs (NAB)

Projet Big Data Avancée n°10 : architecture streaming Kafka, Flume, HBase, Spark Streaming, Spark ML et Zeppelin.
Ce dépôt contient la partie ingestion, stockage et visualisation. Le machine learning et le streaming Spark sont dans la partie B.

## Architecture

```
NAB (CSV) → producteur.py → Kafka (metrics_nab) ─┬→ Flume → HBase (nab_metrics)        historique
                                                 └→ Spark Streaming (partie B)
                                                         │
                          Kafka (predictions_nab) ←──────┘
                                  └→ Flume → HBase (nab_predictions) → Zeppelin
```

Le simulateur rejoue de vraies séries CPU du dataset NAB, ligne par ligne. Flume archive tout ce qui passe dans Kafka, et Zeppelin lit HBase pour afficher l'historique et les prédictions.

## Contenu

| Dossier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka, HBase, Flume, Kafka UI, passerelle REST HBase, Zeppelin |
| `hbase/` | image HBase 2.5.5 (mode standalone) |
| `flume/` | image Flume 1.11 et configuration de l'agent (`conf/kafka-hbase.conf`) |
| `simulateur/` | `producteur.py` (rejeu NAB) et `predictions_test.py` (bouchon de test) |
| `hbase-scripts/` | création de la table |
| `zeppelin/` | notebook à importer (`NAB_Supervision.json`) |

## Installation

Il faut Docker Desktop (avec 6 Go de mémoire au moins) et Python 3.10 ou plus.

**1. Télécharger les archives.** Elles ne sont pas dans le dépôt à cause de leur taille. Depuis la racine du projet (PowerShell) :

```powershell
Invoke-WebRequest "https://archive.apache.org/dist/hbase/2.5.5/hbase-2.5.5-bin.tar.gz" -OutFile "hbase\hbase-2.5.5-bin.tar.gz"
Invoke-WebRequest "https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz" -OutFile "flume\apache-flume-1.11.0-bin.tar.gz"
Copy-Item hbase\hbase-2.5.5-bin.tar.gz flume\
Copy-Item hbase\hbase-site.xml flume\
```

On télécharge depuis le PC et non dans le conteneur, car `archive.apache.org` n'est pas toujours accessible depuis Docker.

**2. Démarrer les conteneurs.**

```powershell
docker compose up -d --build
docker compose ps
```

**3. Créer les tables HBase et les topics Kafka** (une seule fois, après le premier démarrage de HBase, environ 30 secondes) :

```powershell
Get-Content hbase-scripts\create_table.hbase | docker exec -i hbase hbase shell -n
"create 'nab_predictions', {NAME => 'p', VERSIONS => 1}" | docker exec -i hbase hbase shell -n
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic metrics_nab --partitions 1 --replication-factor 1
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic predictions_nab --partitions 1 --replication-factor 1
docker compose restart flume
```

**4. Télécharger les données NAB** dans `simulateur/data/` (les CSV et `combined_windows.json`). Les séries retenues sont des métriques CPU de serveurs :

- entraînement : `ec2_cpu_utilization_24ae8d`, `5f5533`, `77c1ca`, `825cc2`, `ac20cd`, `rds_cpu_utilization_cc0c53`, `e47b3b`, `cpu_utilization_asg_misconfiguration` (dans `data/train/`)
- streaming : `ec2_cpu_utilization_fe7f93`, `53ea38` (dans `data/stream/`)

Source : <https://github.com/numenta/NAB> (dossiers `data/realAWSCloudwatch`, `data/realKnownCause`, et `labels/combined_windows.json`).

**5. Charger l'historique.**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r simulateur\requirements.txt
cd simulateur
python -W ignore producteur.py --mode train --delay 0
cd ..
"count 'nab_metrics'" | docker exec -i hbase hbase shell -n
```

Résultat attendu : 46 274 lignes dans HBase, avec un débit d'environ 3 400 messages par seconde côté producteur.

## Interfaces

| Outil | Adresse |
|---|---|
| Kafka UI | <http://localhost:8085> |
| HBase (état du cluster) | <http://localhost:16010> |
| Zeppelin | <http://localhost:8888> (Import note, fichier `zeppelin/NAB_Supervision.json`) |

## Contrat avec la partie B

**Message d'entrée** (topic `metrics_nab`, broker `kafka:9092` dans le réseau Docker `projet-nab_nab-net`, ou `localhost:29092` depuis la machine) :

```json
{"rowkey": "ec2_cpu_utilization_24ae8d#2014-02-14 14:30:00", "series_id": "ec2_cpu_utilization_24ae8d", "timestamp": "2014-02-14 14:30:00", "value": 0.132, "label": 0}
```

`label` vaut 1 quand le point est dans une fenêtre d'anomalie NAB. Il sert à l'évaluation, jamais comme variable explicative.

**Historique HBase** : table `nab_metrics`, famille `m`, colonnes `m:value` et `m:label`, clé de ligne `series_id#timestamp`. HBase stocke tout en texte : convertir `value` en double et `label` en entier. Les séries `fe7f93` et `53ea38` sont réservées au streaming, il faut les exclure de l'entraînement car elles finissent aussi dans la table.

**Prédictions** (topic `predictions_nab`) : un message JSON par point, avec les champs `rowkey` (recopié de l'entrée), `value`, `label`, `prediction` (0 ou 1) et `score` (un seul nombre). L'ordre des champs est libre. Il faut les cinq, sinon Flume ignore le message sans erreur. Exemple d'écriture depuis Spark :

```python
from pyspark.sql.functions import to_json, struct, col
(pred.select(col("series_id").alias("key"),
             to_json(struct("rowkey", "series_id", "timestamp", "value", "label", "prediction", "score")).alias("value"))
     .writeStream.format("kafka")
     .option("kafka.bootstrap.servers", "kafka:9092")
     .option("topic", "predictions_nab")
     .option("checkpointLocation", "/tmp/chk_pred")
     .start())
```

Flume les écrit dans la table `nab_predictions` (famille `p`), que Zeppelin affiche : précision, rappel, F1, courbes et alertes.

## Tester l'affichage sans le modèle

`predictions_test.py` publie de fausses prédictions (une règle simple sur la moyenne glissante). C'est uniquement pour vérifier la chaîne d'affichage : ce n'est pas le modèle du projet. Avant de brancher les vraies prédictions, vider la table :

```powershell
cd simulateur
python -W ignore predictions_test.py --delay 0
cd ..
"truncate 'nab_predictions'" | docker exec -i hbase hbase shell -n
```

## Démonstration

Rejouer les séries de streaming à vitesse lente pour que les alertes apparaissent en direct :

```powershell
cd simulateur
python -W ignore producteur.py --mode stream --delay 0.1
```

## Problèmes rencontrés

- **HBase ne démarre pas dans Docker** : le ZooKeeper intégré n'écoute que sur `localhost`. Le `Dockerfile` ajoute un relais `socat` qui expose le port 2181 sur l'adresse du conteneur.
- **Flume plante avec `OutOfMemoryError`** : Flume réserve 20 Mo par défaut. L'agent est lancé avec `-Xms256m -Xmx1g`.
- **Flume supprime le sink HBase au démarrage** : avec le sérialiseur regex, la colonne de la clé de ligne doit s'appeler exactement `ROW_KEY`.
- **Conflit de nom de conteneur** : un ancien conteneur `kafka` existait déjà, celui du projet s'appelle donc `kafka-nab`.
- **Channel Flume en mémoire** : rapide mais non durable, les messages en transit sont perdus si l'agent s'arrête.