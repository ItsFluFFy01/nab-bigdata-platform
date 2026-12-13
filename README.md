# Détection d'anomalies en temps réel sur des métriques de serveurs (NAB & SMD)

Projet Big Data Avancée n°10 : architecture streaming **Kafka, Flume, HBase, Spark Streaming, Spark ML, Zeppelin et Streamlit**.  
Ce dépôt contient la partie **Personne A** (ingestion, stockage, pilotage et visualisation). Le machine learning et le streaming Spark (**Personne B**) se branchent sur les topics Kafka et tables HBase décrits plus bas.

---

## Architecture

```
NAB (CSV, 1 métrique CPU) ──► producteur.py     ──► Kafka (metrics_nab, 1 part.) ──┬──► Flume ──► HBase (nab_metrics)
                                                                                     └──► Spark Streaming (B) ──► Kafka (predictions_nab) ──► Flume ──► HBase (nab_predictions)

SMD (TXT, 38 métriques)   ──► producteur_smd.py ──► Kafka (metrics_smd, 4 part.) ──┬──► Flume ──► HBase (smd_metrics)
                                                                                     └──► Spark Streaming (B) ──► Kafka (predictions_smd) ──► Flume ──► HBase (smd_predictions)

• Streamlit (http://localhost:8501) : choix NAB / SMD, pilotage des simulateurs et visualisation HBase en direct (via HBase REST :8086)
• Zeppelin  (http://localhost:8888) : notebook de supervision historique et prédictions NAB
```

---

## Contenu du dépôt

| Dossier / Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Kafka, HBase, Flume, Kafka UI, passerelle HBase REST (`8086`), Zeppelin |
| `hbase/` | Image HBase 2.5.5 (mode standalone) |
| `flume/` | Image Flume 1.11 et configuration de l'agent (`conf/kafka-hbase.conf` pour NAB & SMD) |
| `hbase-scripts/` | Script idempotent de création des 4 tables HBase (`create_table.hbase`) |
| `simulateur/` | `producteur.py` (NAB), `producteur_smd.py` (SMD), `download_smd.py`, et bouchons `predictions_test*.py` |
| `zeppelin/` | Notebooks à importer (`NAB_Supervision.json` et `SMD_Supervision.json`) |
| `app_streamlit.py` | Interface Streamlit de pilotage (NAB / SMD) et lecture HBase en direct |

---

## Installation pas à pas (Windows / PowerShell)

**Prérequis :** Docker Desktop démarré (avec au moins 6 Go de RAM) et Python 3.10+.

### 1. Télécharger les archives HBase et Flume

Elles ne sont pas versionnées dans Git à cause de leur taille. Depuis la racine du projet :

```powershell
Invoke-WebRequest "https://archive.apache.org/dist/hbase/2.5.5/hbase-2.5.5-bin.tar.gz" -OutFile "hbase\hbase-2.5.5-bin.tar.gz"
Invoke-WebRequest "https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz" -OutFile "flume\apache-flume-1.11.0-bin.tar.gz"
Copy-Item hbase\hbase-2.5.5-bin.tar.gz flume\
Copy-Item hbase\hbase-site.xml flume\
```

### 2. Démarrer les conteneurs Docker

```powershell
docker compose up -d --build
docker compose ps
```

Attendre ~30 secondes que HBase et Kafka soient prêts.

### 3. Créer les 4 tables HBase et les 4 topics Kafka

> **Important :** on arrête brièvement Flume pendant la création des topics pour éviter que Kafka n'auto-crée `metrics_smd` avec 1 seule partition au lieu de 4.

```powershell
docker compose stop flume

# Tables HBase : nab_metrics, nab_predictions, smd_metrics, smd_predictions
Get-Content hbase-scripts\create_table.hbase | docker exec -i hbase hbase shell -n

# Topics Kafka NAB (1 partition)
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic metrics_nab --partitions 1 --replication-factor 1
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic predictions_nab --partitions 1 --replication-factor 1

# Topics Kafka SMD (4 partitions sur metrics_smd pour les 28 serveurs)
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic metrics_smd --partitions 4 --replication-factor 1
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic predictions_smd --partitions 1 --replication-factor 1

docker compose start flume
```

### 4. Installer l'environnement Python

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r simulateur\requirements.txt
```

### 5. Préparer les données NAB et SMD

- **NAB** (déjà dans `simulateur/data/` si cloné complet, sinon source <https://github.com/numenta/NAB>) :
  - `data/train/` : `ec2_cpu_utilization_24ae8d`, `5f5533`, `77c1ca`, `825cc2`, `ac20cd`, `rds_cpu_utilization_cc0c53`, `e47b3b`, `cpu_utilization_asg_misconfiguration`
  - `data/stream/` : `ec2_cpu_utilization_fe7f93`, `53ea38`
- **SMD** (téléchargement automatique des 28 machines × 38 métriques depuis GitHub) :

```powershell
python simulateur\download_smd.py
```

### 6. Charger les historiques d'entraînement dans HBase

```powershell
# Historique NAB (~46 274 lignes dans nab_metrics)
python -W ignore simulateur\producteur.py --mode train --delay 0

# Historique SMD (~708 405 lignes dans smd_metrics, 28 machines)
python -W ignore simulateur\producteur_smd.py --mode train --delay 0
```

Vérification dans HBase :

```powershell
"count 'nab_metrics'" | docker exec -i hbase hbase shell -n
"count 'smd_metrics'" | docker exec -i hbase hbase shell -n
```

### 7. Lancer l'interface Streamlit

```powershell
streamlit run app_streamlit.py
```

---

## Interfaces disponibles

| Outil | Adresse |
|---|---|
| **Streamlit** (choix NAB / SMD, pilotage & flux HBase en direct) | <http://localhost:8501> |
| **Kafka UI** (topics, partitions, messages) | <http://localhost:8085> |
| **HBase Master** (état du cluster) | <http://localhost:16010> |
| **HBase REST** (API lue par Streamlit / Zeppelin) | <http://localhost:8086> |
| **Zeppelin** (importer `zeppelin/NAB_Supervision.json` et `zeppelin/SMD_Supervision.json`) | <http://localhost:8888> |

---

## Contrat avec la partie B (Spark ML & Spark Streaming)

Depuis un conteneur sur le réseau Docker `projet-nab_nab-net`, le broker Kafka est `kafka:9092`. Depuis la machine hôte (Windows), il est joignable sur `localhost:29092`.

### 1. Contrat NAB

- **Topic d'entrée (`metrics_nab`)** :
  ```json
  {"rowkey": "ec2_cpu_utilization_24ae8d#2014-02-14 14:30:00", "series_id": "ec2_cpu_utilization_24ae8d", "timestamp": "2014-02-14 14:30:00", "value": 0.132, "label": 0}
  ```
- **Table HBase (`nab_metrics`, famille `m`)** : `m:value`, `m:label`, clé `series_id#timestamp`. Exclure `fe7f93` et `53ea38` de l'entraînement (réservées au streaming).
- **Topic de prédictions (`predictions_nab`)** : JSON contenant `rowkey`, `value`, `label`, `prediction` (0 ou 1) et `score`. Archivé par Flume dans `nab_predictions` (famille `p`).

```python
from pyspark.sql.functions import to_json, struct, col
(pred.select(col("series_id").alias("key"),
             to_json(struct("rowkey", "series_id", "timestamp", "value", "label", "prediction", "score")).alias("value"))
     .writeStream.format("kafka")
     .option("kafka.bootstrap.servers", "kafka:9092")
     .option("topic", "predictions_nab")
     .option("checkpointLocation", "/tmp/chk_pred_nab")
     .start())
```

### 2. Contrat SMD (28 machines × 38 métriques)

- **Topic d'entrée (`metrics_smd`, 4 partitions, clé = `machine`)** :
  ```json
  {"rowkey": "machine-1-1#000000", "machine": "machine-1-1", "step": 0, "m0": 0.075, "...", "m37": 0.0, "label": 0}
  ```
  - En mode `train` (~708 405 lignes) : données normales (`label = 0`).
  - En mode `test` (~708 405 lignes) : flux annoté d'anomalies (`label = 0` ou `1`).
- **Table HBase (`smd_metrics`, famille `m`)** : colonnes `m:m0` à `m:m37` et `m:label`, clé `machine#000000`.
- **Topic de prédictions (`predictions_smd`)** : JSON contenant `rowkey`, `label`, `prediction` (0 ou 1) et `score`. Archivé par Flume dans `smd_predictions` (famille `p`) et affiché en direct dans Streamlit.

---

## Tester l'affichage sans modèle Spark (bouchons)

Les scripts `predictions_test.py` (NAB) et `predictions_test_smd.py` (SMD) publient de fausses prédictions (moyenne glissante) pour vérifier l'affichage avant de brancher Spark Streaming. **Vider les tables de prédictions avant de brancher le vrai modèle :**

```powershell
"truncate 'nab_predictions'" | docker exec -i hbase hbase shell -n
"truncate 'smd_predictions'" | docker exec -i hbase hbase shell -n
```

---

## Problèmes connus & solutions

- **Docker Desktop non démarré** : si `docker compose up -d` renvoie `open //./pipe/dockerDesktopLinuxEngine`, lancer Docker Desktop et attendre qu'il soit prêt.
- **Topic SMD créé à 1 partition** : toujours stopper Flume (`docker compose stop flume`) avant de recréer un topic, sinon Flume déclenche l'auto-création à 1 partition.
- **HBase ne démarre pas dans Docker** : le ZooKeeper intégré n'écoute que sur `localhost` ; `hbase/Dockerfile` ajoute un relais `socat` sur le port `2181`.
- **Flume `OutOfMemoryError`** : l'agent est lancé avec `-Xms256m -Xmx1g` dans `flume/Dockerfile`.
- **Flume ignore des messages** : avec `RegexHBase2EventSerializer`, la colonne de clé doit s'appeler `ROW_KEY` et tous les champs attendus par le regex doivent être présents dans le JSON.
