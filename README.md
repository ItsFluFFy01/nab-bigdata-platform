# Projet NAB : détection d'anomalies en temps réel (Kafka, Flume, HBase, Spark, Zeppelin)

Partie A (ingestion, stockage, visualisation) : Misbah Lamyae.
Partie B (Spark ML, Spark Streaming) : binôme.

## 1. Architecture

```
NAB (CSV) -> producteur.py -> Kafka (topic metrics_nab) -+-> Flume -> HBase (table nab_metrics)  [historique]
                                                         +-> Spark Streaming (partie B)           [temps réel]
                                                                      |
                                                           HBase (table nab_predictions)
                                                                      |
                                                                  Zeppelin
```

| Brique | Version | Conteneur | Accès depuis une machine | Accès depuis un conteneur |
|---|---|---|---|---|
| Kafka (KRaft) | 3.7.0 | kafka-nab | localhost:29092 | kafka:9092 |
| HBase (standalone) | 2.5.5 | hbase | http://localhost:16010 (UI) | hbase:2181 (ZooKeeper) |
| Flume | 1.11.0 (sink hbase2) | flume-nab | | |
| Kafka UI | latest | kafka-ui-nab | http://localhost:8085 | |

Tous les conteneurs sont sur le réseau Docker `nab-net`. Pour que Spark (partie B) joigne Kafka et HBase, son conteneur doit rejoindre ce réseau (nom réel du réseau : `docker network ls`, probablement `projet-nab_nab-net`).

## 2. Données

- 10 séries CPU de NAB (realAWSCloudwatch et realKnownCause), une par "serveur".
- Entraînement / historique (8 séries, 46 274 points) : ec2_cpu_utilization_24ae8d, 5f5533, 77c1ca, 825cc2, ac20cd, rds_cpu_utilization_cc0c53, e47b3b, cpu_utilization_asg_misconfiguration.
- Réservées au streaming (2 séries, 8 064 points, jamais vues à l'entraînement) : ec2_cpu_utilization_fe7f93, 53ea38.
- Environ 10 % des points ont label = 1 (fenêtres d'anomalies de combined_windows.json).

## 3. Contrat des messages Kafka

Topic `metrics_nab`, 1 partition (ordre des points garanti), un message JSON par point, clé Kafka = series_id.

```json
{"rowkey": "ec2_cpu_utilization_24ae8d#2014-02-14 14:30:00", "series_id": "ec2_cpu_utilization_24ae8d", "timestamp": "2014-02-14 14:30:00", "value": 0.132, "label": 0}
```

- `rowkey` sert uniquement à Flume : à ignorer côté Spark.
- `label` (0/1) sert à l'évaluation. Il ne doit jamais être utilisé comme feature.
- `timestamp` au format `yyyy-MM-dd HH:mm:ss`.

## 4. HBase : table de l'historique

- Table `nab_metrics`, une seule column family `m`, VERSIONS = 1.
- Colonnes `m:value` et `m:label`.
- Clé de ligne : `series_id#timestamp` (ex. `ec2_cpu_utilization_24ae8d#2014-02-14 14:30:00`).
  Les lignes sont triées par clé, donc toute une série est contiguë et chronologique.
- **Toutes les valeurs sont stockées en texte** (octets d'une chaîne) : `"0.132"`, `"0"`. Il faut convertir : `value` en double, `label` en int.
- L'écriture est idempotente : renvoyer un point écrase la ligne existante.

Lecture rapide d'une série dans le shell HBase :

```
scan 'nab_metrics', {STARTROW => 'ec2_cpu_utilization_24ae8d#', STOPROW => 'ec2_cpu_utilization_24ae8d#~'}
```

## 5. Où écrire les prédictions (proposition à valider)

Table `nab_predictions`, famille `p`, **même clé de ligne que nab_metrics**, colonnes :

- `p:score` : score d'anomalie (double, en texte)
- `p:prediction` : 0 ou 1 (en texte)
- optionnel : `p:model` : nom du modèle retenu

Avantage : le réel et le prédit se rejoignent par simple jointure sur la clé. Création :

```powershell
"create 'nab_predictions', {NAME => 'p', VERSIONS => 1}" | docker exec -i hbase hbase shell -n
```

Si une autre solution est préférée (table temporaire Spark, fichier), le dire à Lamyae : Zeppelin s'adaptera.

## 6. Lancer l'infrastructure (PowerShell, depuis la racine du dépôt)

Prérequis : Docker Desktop démarré, Python 3.

1. Télécharger les deux archives (non versionnées, ~300 Mo) dans `hbase\` et `flume\` :

```powershell
Invoke-WebRequest "https://archive.apache.org/dist/hbase/2.5.5/hbase-2.5.5-bin.tar.gz" -OutFile "hbase\hbase-2.5.5-bin.tar.gz"
Invoke-WebRequest "https://archive.apache.org/dist/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz" -OutFile "flume\apache-flume-1.11.0-bin.tar.gz"
Copy-Item hbase\hbase-2.5.5-bin.tar.gz flume\
Copy-Item hbase\hbase-site.xml flume\
```

2. Démarrer et créer le topic et la table :

```powershell
docker compose up -d --build
docker exec kafka-nab /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic metrics_nab --partitions 1 --replication-factor 1
Get-Content hbase-scripts\create_table.hbase | docker exec -i hbase hbase shell -n
```

3. Récupérer les données NAB (CSV + fenêtres d'anomalies) : voir `simulateur\telecharger_donnees.ps1` si présent, sinon la liste des séries ci-dessus et https://github.com/numenta/NAB (dossiers data/ et labels/combined_windows.json) vers `simulateur\data\train`, `simulateur\data\stream` et `simulateur\data\combined_windows.json`.

4. Simulateur :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r simulateur\requirements.txt
cd simulateur
python -W ignore producteur.py --mode train --delay 0          # historique : 46 274 messages, ~3 400 msg/s
python -W ignore producteur.py --mode stream --delay 0.1       # streaming : 2 séries réservées
```

Options : `--mode train|stream|all`, `--delay` (secondes entre deux points, 0 = rapide), `--limit N` (N points par série).

5. Vérifier :

```powershell
"count 'nab_metrics', CACHE => 1000" | docker exec -i hbase hbase shell -n     # attendu : 46274 après --mode train
```

## 7. Pièges connus

- Un conteneur `kafka` d'un autre projet peut exister : ici le conteneur s'appelle `kafka-nab` pour éviter le conflit.
- HBase standalone : ZooKeeper n'écoutait qu'en local, d'où le relais `socat` dans `hbase/Dockerfile`. Ne pas le retirer.
- Flume : la JVM est lancée avec `-Xmx1g` (20 Mo par défaut provoquent un OutOfMemoryError).
- Flume : le sérialiseur Regex exige que la première colonne s'appelle `ROW_KEY`.
- Le channel Flume est en mémoire : des messages en transit sont perdus en cas de crash (compromis débit / durabilité).
- Docker Hub est parfois instable : relancer le build si `i/o timeout`.
- Après un `docker compose up --build`, attendre ~40 s que HBase soit prêt avant de tester.