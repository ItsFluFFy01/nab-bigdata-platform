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
| `spark/` | Batch ML (`export*.py`, `train*.py`, `commun*.py`) et Spark Streaming (`streaming.py`, `streaming_smd.py`) |
| `zeppelin/` | Notebooks à importer (`NAB_Supervision.json` et `SMD_Supervision.json`) |
| `app_streamlit.py` | Interface Dark Enterprise (`PulseOps`) : 5 pages de supervision, automatisation Batch & Streaming |
| `dashboard_backend.py` | Backend Streamlit : scanner HBase REST (regroupé par `rowkey`), pilotage Docker/Spark et explorateur local |
| `.streamlit/config.toml` | Thème Dark Enterprise Streamlit (`#0B1220`, `#111C2E`, `#22D3EE`) |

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

---

## Fonctionnement détaillé du Batch ML et du Streaming Spark

La couche analytique (dossier `spark/`, monté dans le conteneur `spark-nab` sur `/opt/app`) implémente deux pipelines complets pour **NAB** (univarié) et **SMD** (multivarié 38D).

### 1. Phase Batch (HBase → Export → Entraînement & Sélection)

1. **Export depuis HBase REST** (`spark/export.py` pour NAB, `spark/export_smd.py` pour SMD) :
   - Interroge la passerelle HBase REST (`HBASE_REST_URL`, soit `http://hbase-rest:8080` dans Docker ou `http://localhost:8086` depuis l'hôte) via `PUT /<table>/scanner`.
   - Regroupe les cellules par `rowkey` (essentiel pour `smd_metrics` qui comporte 39 colonnes `m0..m37` + `label`) et génère `spark/data/historique.csv` (NAB, en excluant les 2 séries streaming `fe7f93` et `53ea38`) ou `spark/data/smd_historique.csv` (SMD).
2. **Feature engineering & Entraînement multi-modèles** :
   - **NAB (`spark/train.py` & `spark/commun.py`)** : découpe chaque série en train (60 %) / validation (20 %) / test (20 %), calcule 7 variables glissantes sur `FENETRE = 48` points (`z`, `abs_z`, `delta`, `ecart_court`, `lag1`, `lag2`, `lag3`), puis entraîne sur données saines (`label == 0`) :
     - `zscore` (référence statistique),
     - `kmeans` (Spark ML `Pipeline` : `VectorAssembler` → `StandardScaler` → `KMeans(k=4)`),
     - `erreur_prediction` (Spark ML `Pipeline` : `VectorAssembler` → `GBTRegressor`),
     - `isolation_forest` (`sklearn.ensemble.IsolationForest`).
   - **SMD (`spark/train_smd.py` & `spark/commun_smd.py`)** : lit directement `smd_historique.csv` côté JVM Spark (`master("local[2]")`, `spark.driver.memory=512m`) et entraîne sur les 38 métriques `m0..m37` :
     - `zscore_max` (RMS des 5 plus grands écarts normalisés),
     - `kmeans` (Spark ML `Pipeline` : `VectorAssembler` → `StandardScaler` → `KMeans(k=8)`),
     - `pca_reconstruction` (Spark ML `Pipeline` : `VectorAssembler` → `StandardScaler` → `PCA(k=10)`, score = erreur de reconstruction L2),
     - `isolation_forest` (`IsolationForest`).
     - **Détecteur temporel par machine** (`DetecteurMachine`, variantes `iforest_temporel`, `knn_temporel`, `zscore_temporel`, `ensemble_temporel`) : un modèle par machine (régimes très différents d'un serveur à l'autre), features `[valeur | moyenne glissante | écart-type glissant]` sur 10 points, score normalisé par le quantile 99 % de données saines non vues, puis lissage causal sur 5 points. Les trois composantes (IsolationForest, kNN, z-score max) sont moyennées dans l'ensemble. En streaming, `ScoreurFlux` conserve par machine les 9 derniers points et les 4 derniers scores pour reproduire exactement le calcul batch.
     - L'évaluation (`Precision`, `Recall`, `F1`, `ROC-AUC`) et le calibrage du seuil optimal s'effectuent sur `spark/data/smd_eval.csv` (construit depuis `simulateur/data_smd/test/` et `test_label/`).
3. **Sauvegarde des artefacts** :
   - `spark/modeles/` (NAB) et `spark/modeles_smd/` (SMD) contiennent `comparaison.csv`, `config.json` (nom du modèle retenu + `seuil` optimal), et le modèle sérialisé (`iforest.joblib`, `detecteurs.joblib` pour le détecteur temporel SMD, ou `pipeline/` Spark ML `PipelineModel`, plus `stats.json` pour SMD).

### 2. Phase Streaming Temps Réel (Kafka → Spark Structured Streaming → Kafka → Flume → HBase)

Le flux temps réel suit exactement le même pipeline de bout en bout pour les deux datasets :

1. **Producteur Kafka** (`simulateur/producteur.py` ou `producteur_smd.py`) publie chaque mesure en JSON sur `metrics_nab` ou `metrics_smd`.
2. **Double consommation Kafka** :
   - **Flume** (`flume/conf/kafka-hbase.conf`) archive en parallèle les métriques brutes dans HBase (`nab_metrics` / `smd_metrics`).
   - **Spark Structured Streaming** (`spark/streaming.py` / `spark/streaming_smd.py`) lit le flux Kafka (`kafka:9092`, `startingOffsets = latest`) :
     - **NAB (`streaming.py`)** : micro-batches toutes les **5 secondes** (`checkpointLocation = /tmp/chk_nab`). Dans `foreachBatch(traiter)`, maintient un historique glissant en mémoire par `series_id` (`FENETRE = 48` derniers points) afin de recalculer exactement les mêmes 7 features (`ajouter_features`) qu'en Batch avant d'appeler `scorer(...)`.
     - **SMD (`streaming_smd.py`)** : micro-batches toutes les **3 secondes** (`checkpointLocation = /tmp/chk_smd`). Parse les 38 métriques `m0..m37`, applique le modèle retenu (`detecteurs.joblib` via `ScoreurFlux`, `PipelineModel` ou `iforest.joblib` via `scorer_smd(...)`).
3. **Décision & Publication des prédictions** :
   - Chaque point reçoit `score` (continu) et `prediction = int(score > seuil)`.
   - Spark écrit les résultats JSON dans le topic Kafka de sortie (`predictions_nab` ou `predictions_smd`).
4. **Archivage HBase & Restitution** :
   - Flume consomme `predictions_nab` / `predictions_smd` via `RegexHBase2EventSerializer` et écrit dans HBase (`nab_predictions` / `smd_predictions`, famille `p`).
   - Streamlit (`app_streamlit.py`) et Zeppelin (`:8888`) interrogent HBase REST (`:8086` / `:8080`) pour afficher les courbes, alertes, scores et métriques en direct.

---

## Utilisation du Batch et du Streaming dans le Terminal (PowerShell)

Toutes les commandes Spark sont exécutées dans le conteneur `spark-nab` (où PySpark 3.5.1 et le connecteur Kafka sont pré-installés) avec `--driver-memory 512m` pour garantir la stabilité mémoire de Docker Desktop.

### 1. Exécuter le pipeline Batch depuis le terminal

**Pour NAB :**
```powershell
# Export HBase -> spark/data/historique.csv
docker exec -e HBASE_REST_URL=http://hbase-rest:8080 spark-nab python3 /opt/app/export.py

# Entraînement & sélection du meilleur modèle -> spark/modeles/
docker exec spark-nab /opt/spark/bin/spark-submit --driver-memory 512m /opt/app/train.py
```

**Pour SMD :**
```powershell
# Export HBase -> spark/data/smd_historique.csv (ex. 20 000 lignes)
docker exec -e HBASE_REST_URL=http://hbase-rest:8080 spark-nab python3 /opt/app/export_smd.py --machines machine-1-1 machine-1-2 --max-rows 20000

# Générer spark/data/smd_eval.csv depuis les fichiers test/ + test_label/ locaux
.\.venv\Scripts\python.exe -c "import sys; sys.path.insert(0, '.'); from dashboard_backend import prepare_smd_eval_from_local; print(prepare_smd_eval_from_local(['machine-1-1', 'machine-1-2']))"

# Entraînement & sélection -> spark/modeles_smd/
docker exec spark-nab /opt/spark/bin/spark-submit --driver-memory 512m /opt/app/train_smd.py
```

### 2. Exécuter le Streaming temps réel depuis le terminal

**Étape A — (Optionnel) Nettoyer d'anciennes prédictions de test :**
```powershell
"truncate 'nab_predictions'" | docker exec -i hbase hbase shell -n
"truncate 'smd_predictions'" | docker exec -i hbase hbase shell -n
```

**Étape B — Démarrer Spark Streaming dans `spark-nab` :**
```powershell
# Streaming NAB (en arrière-plan avec logs dans /tmp/spark_nab.log)
docker exec -d spark-nab bash -c "nohup /opt/spark/bin/spark-submit --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/app/streaming.py > /tmp/spark_nab.log 2>&1 < /dev/null &"

# OU Streaming SMD
docker exec -d spark-nab bash -c "nohup /opt/spark/bin/spark-submit --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/app/streaming_smd.py > /tmp/spark_smd.log 2>&1 < /dev/null &"
```

**Étape C — Suivre les logs Spark Streaming :**
```powershell
docker exec spark-nab tail -f /tmp/spark_nab.log
# ou pour SMD :
docker exec spark-nab tail -f /tmp/spark_smd.log
```

**Étape D — Rejouer un flux temps réel dans Kafka (dans un autre terminal) :**
```powershell
# Flux NAB (séries réservées au streaming)
.\.venv\Scripts\python.exe simulateur\producteur.py --mode stream --delay 0.05 --limit 600

# Flux SMD (données test annotées)
.\.venv\Scripts\python.exe simulateur\producteur_smd.py --mode test --machines machine-1-1 --delay 0.05 --limit 600
```

**Étape E — Vérifier et arrêter Spark Streaming :**
```powershell
docker exec spark-nab ps -ef
docker exec spark-nab pkill -f streaming.py
docker exec spark-nab pkill -f streaming_smd.py
```

---

## Fonctionnement dans Streamlit & Guide d'utilisation du Dashboard (`PulseOps`)

L'interface `app_streamlit.py` (appuyée sur `dashboard_backend.py` et `.streamlit/config.toml`) automatise l'ensemble des commandes ci-dessus sans avoir à manipuler le terminal.

### Comment Streamlit orchestre le système
- **Lecture HBase REST (`scan_hbase_table`)** : interroge `http://localhost:8086` et regroupe les cellules par `rowkey` pour reconstruire des lignes complètes (indispensable pour les 39 colonnes SMD).
- **Automatisation Batch** : exécute `docker exec ... export*.py`, prépare `smd_eval.csv` si SMD est actif, puis lance `spark-submit --driver-memory 512m train*.py` en affichant les logs en direct.
- **Automatisation Streaming** : démarre/arrête `streaming.py` ou `streaming_smd.py` dans `spark-nab` via `docker exec -d`, lance `producteur*.py` en sous-processus Python, et lit `/tmp/spark_*.log`.
- **Actualisation Live à 5 secondes** : la page **Live Monitoring** utilise `@st.fragment(run_every=5)` pour relire HBase toutes les 5 secondes sans recharger toute l'application.

### Lancement et utilisation pas à pas

1. **Démarrer le dashboard :**
   ```powershell
   .\.venv\Scripts\python.exe -m streamlit run app_streamlit.py
   ```
   Ouvrir <http://localhost:8501>.

2. **Barre latérale permanente (contrôle global) :**
   - **ESPACE DE TRAVAIL** : navigation entre les 5 pages.
   - **DATASET ACTIF** : bascule instantanée entre **`NAB`** et **`SMD`**.
   - **SANTÉ TEMPS RÉEL** : statut live de `HBase REST`, `Spark Streaming`, `Producteur Kafka` et du `Modèle Batch`.
   - **Case `Confirmer prédictions réelles Spark`** : sécurité empêchant d'afficher d'anciens bouchons `predictions_test*.py` comme des résultats du modèle. **À cocher** après avoir vidé les prédictions et démarré le vrai Spark Streaming.

3. **Les 5 pages du dashboard :**
   - **`Overview`** : vue synthétique AIOps — bannière de statut, KPIs de référence, cartes pédagogiques comparant **NAB** et **SMD**, graphique multi-entités HBase, donut Normal/Anormal et table des anomalies récentes.
   - **`Datasets Explorer`** : exploration locale détaillée — catalogue et courbes **NAB** avec fenêtres d'anomalies ; catalogue **SMD** (28 machines), sélection multi-métriques (`m0..m37`), **matrice de corrélation 38×38** et **heatmap temporelle Z-score**.
   - **`Live Monitoring`** : sélection de la série/machine et des métriques, slider de zoom temporel, bouton **`Actualisation auto (5s)`**, double graphique synchronisé (**Signal + anomalies réelles `●` + alertes Spark `◇`** en haut, **Score d'anomalie vs Seuil** en bas) et journal des 30 dernières lignes HBase.
   - **`Anomaly Detection`** :
     - *1. Modèles Batch Spark ML* : podium du modèle retenu (`config.json`), barres comparatives et **Radar chart** (`Precision`, `Recall`, `F1`, `ROC-AUC`).
     - *2. Évaluation Streaming en direct* : `Precision`, `Recall`, `F1`, `Accuracy`, `FP`/`FN`, **Matrice de confusion**, répartition `TN/FP/FN/TP` et courbe signal/alertes.
   - **`Pipeline & Infrastructure`** : état des 7 conteneurs Docker, **diagramme Sankey** interactif des flux, topics Kafka, tables HBase, pilotage complet (**`⚡ Tout Automatiser (Spark + Flux)`**, Démarrer/Arrêter Spark, Lancer/Arrêter flux, **`🧹 Vider nab_predictions / smd_predictions`**), bouton **`🚀 Lancer le Pipeline Batch Complet`**, journaux Spark et accès rapides (`Kafka UI :8085`, `HBase Master :16010`, `Zeppelin :8888`).
