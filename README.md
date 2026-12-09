# Projet NAB — Ingestion et stockage des données

## 1. Présentation

Ce dépôt contient la partie ingestion et stockage du projet Big Data Avancée, réalisé dans le cadre du travail en binôme à l'ENSA El Jadida.

L'objectif est de construire un pipeline permettant de collecter des métriques issues du dataset NAB, de les transmettre via Kafka et Flume, puis de les stocker dans HBase.

Cette partie fournit à la personne chargée du Machine Learning l'historique nécessaire pour effectuer le prétraitement, entraîner et évaluer les modèles Spark ML.

## 2. Architecture du pipeline

```text
Dataset NAB
    |
    v
Simulateur Python
    |
    v
Apache Kafka
    |  Topic: metrics_nab
    v
Apache Flume
    |
    v
Apache HBase
    |
    v
Lecture de l'historique par Spark
    |
    v
Prétraitement et entraînement Spark ML
    |
    v
Spark Streaming et prédictions
```

## 3. Technologies utilisées

- Python : lecture des fichiers CSV et génération des événements.
- Apache Kafka : transport des événements.
- Apache Flume : ingestion des messages.
- Apache HBase : stockage de l'historique.
- Apache Spark : exploitation des données et Machine Learning.

## 4. Organisation des données du simulateur

Les données utilisées par le simulateur sont organisées dans le dossier `data/` :

```text
data/
├── train/
│   ├── cpu_utilization_asg_misconfiguration.csv
│   ├── ec2_cpu_utilization_5f5553.csv
│   ├── ec2_cpu_utilization_24ae8d.csv
│   ├── ec2_cpu_utilization_77c1ca.csv
│   ├── ec2_cpu_utilization_825cc2.csv
│   ├── ec2_cpu_utilization_ac20cd.csv
│   ├── rds_cpu_utilization_cc0c53.csv
│   └── rds_cpu_utilization_e47b3b.csv
├── stream/
│   ├── ec2_cpu_utilization_53ea38.csv
│   └── ec2_cpu_utilization_fe7f93.csv
└── combined_windows.json
```

Le dossier `train/` contient les séries utilisées pour l'ingestion des données historiques.

Le dossier `stream/` contient les séries réservées à la simulation des nouvelles données en temps réel.

Le fichier `combined_windows.json` contient les fenêtres temporelles des anomalies associées aux différentes séries. Il est utilisé par le simulateur pour attribuer automatiquement un label à chaque mesure.

## 5. Fonctionnement du simulateur Python

Le fichier `producteur.py` lit les fichiers CSV et transforme chaque mesure en événement JSON.

Chaque événement contient les informations suivantes :

| Champ | Description |
|---|---|
| `rowkey` | Identifiant unique composé de `series_id#timestamp` |
| `series_id` | Identifiant de la série |
| `timestamp` | Date et heure de la mesure |
| `value` | Valeur de la métrique |
| `label` | 1 si la mesure appartient à une fenêtre d'anomalie, sinon 0 |

Exemple de message généré :

```json
{
  "rowkey": "ec2_cpu_utilization_fe7f93#2014-04-16 02:19:00",
  "series_id": "ec2_cpu_utilization_fe7f93",
  "timestamp": "2014-04-16 02:19:00",
  "value": 12.5,
  "label": 0
}
```

Le message est ensuite envoyé vers le topic Kafka `metrics_nab`, avec `series_id` comme clé Kafka.

### Modes d'exécution

Le simulateur propose trois modes :

| Mode | Fonctionnement |
|---|---|
| `train` | Rejoue les fichiers CSV du dossier `data/train/` |
| `stream` | Rejoue les fichiers CSV du dossier `data/stream/` |
| `all` | Rejoue les séries des deux dossiers |

Exécuter l'ingestion historique :

```powershell
python -W ignore producteur.py --mode train
```

Lancer la simulation des données en streaming :

```powershell
python -W ignore producteur.py --mode stream --delay 0.1 --limit 100
```

Cette commande envoie au maximum 100 points par série, avec une pause de 0,1 seconde entre deux messages d'une même série.

Pour tester le simulateur sans envoyer de messages à Kafka :

```powershell
python producteur.py --mode stream --limit 5 --dry-run
```

Cette option affiche les événements JSON générés dans le terminal.

**Remarque :** le simulateur utilise par défaut `localhost:29092` pour se connecter à Kafka depuis la machine hôte. Cette adresse peut être modifiée avec l'option `--bootstrap`.

## 6. Accéder à l'infrastructure

### Prérequis

- Docker Desktop installé et démarré.
- Git installé.
- Le dépôt du projet cloné localement.

Cloner le projet :

```powershell
git clone https://github.com/ItsFluFFy01/nab-bigdata-platform
cd nab-bigdata-platform
```

Démarrer l'infrastructure :

```powershell
docker compose up -d
```

Vérifier l'état des conteneurs :

```powershell
docker compose ps
```

Les services Kafka, Flume et HBase doivent être démarrés.

## 7. Accéder à HBase

La table contenant l'historique des métriques est :

**Nom de la table :** `nab_metrics`

**Famille de colonnes :** `m`

| Colonne | Description |
|---|---|
| `m:value` | Valeur de la métrique |
| `m:label` | Label réel de la donnée |

**Format de la Row Key :**

```text
series_id#timestamp
```

### 7.1 Ouvrir HBase Shell

Identifier d'abord le nom du service HBase :

```powershell
docker compose ps
```

Puis ouvrir le shell HBase en remplaçant `<service_hbase>` par le nom réel du service :

```powershell
docker compose exec <service_hbase> hbase shell
```

### 7.2 Vérifier la table

```ruby
list
describe 'nab_metrics'
```

### 7.3 Consulter les données

Afficher les 10 premières lignes :

```ruby
scan 'nab_metrics', {LIMIT => 10}
```

Afficher uniquement les valeurs et les labels :

```ruby
scan 'nab_metrics', {
  COLUMNS => ['m:value', 'm:label'],
  LIMIT => 10
}
```

Afficher une série spécifique :

```ruby
scan 'nab_metrics', {
  ROWPREFIXFILTER => 'ec2_cpu_utilization_825cc2#',
  LIMIT => 10
}
```

Récupérer une ligne précise :

```ruby
get 'nab_metrics', 'ROW_KEY_EXACTE'
```

Remplacer `ROW_KEY_EXACTE` par une clé réellement obtenue avec la commande `scan`.

### 7.4 Vérifier le volume des données

```ruby
count 'nab_metrics'
```

Dernier comptage observé :

```text
46474 row(s)
```

Temps d'exécution observé : environ 2,3 secondes.

Ce nombre correspond au dernier test réalisé et peut évoluer si de nouvelles données sont ajoutées.

## 8. Informations pour la partie Machine Learning

### 8.1 Accès à l'historique

La personne B doit exploiter les données stockées dans `nab_metrics` pour construire son jeu d'entraînement.

Les informations disponibles sont :

- L'identifiant de la série dans la Row Key.
- Le timestamp dans la Row Key.
- La valeur de la métrique dans `m:value`.
- Le label réel dans `m:label`.

Les valeurs HBase sont stockées sous forme de texte. Il faudra donc convertir les valeurs numériques et les labels vers les types adaptés avant le prétraitement.

### 8.2 Lecture depuis Spark

L'objectif est de charger les données HBase dans un DataFrame Spark.

Deux possibilités sont envisageables :

**Option 1 — Connecteur Spark-HBase**

Utiliser un connecteur compatible avec les versions de Spark et HBase installées pour lire directement la table.

**Option 2 — Export des données**

Exporter les données HBase vers un fichier CSV ou Parquet, puis les charger dans Spark :

```python
df = spark.read.csv(
    "data/nab_metrics.csv",
    header=True,
    inferSchema=True
)

df.show(10)
df.printSchema()
```

Cette deuxième méthode peut servir de solution intermédiaire si le connecteur Spark-HBase pose des problèmes de compatibilité.

**Remarque :** la lecture directe depuis Spark et la procédure d'export restent à configurer. Le shell HBase permet déjà de vérifier et de consulter les données, mais ne constitue pas à lui seul l'intégration Spark.

### 8.3 Travail attendu sur les données

À partir de l'historique récupéré, la personne B pourra :

1. Préparer et nettoyer les données.
2. Convertir les types des colonnes.
3. Construire les features nécessaires.
4. Séparer les données d'entraînement et de test.
5. Entraîner plusieurs modèles Spark ML.
6. Comparer les performances avec les métriques adaptées.
7. Sélectionner et sauvegarder le meilleur modèle.

## 9. Configuration Kafka

Le topic utilisé pour l'ingestion est :

```text
metrics_nab
```

Adresses de connexion :

| Environnement | Adresse |
|---|---|
| Depuis un conteneur Docker | `kafka:9092` |
| Depuis la machine hôte | `localhost:29092` |

Les messages sont produits par le simulateur Python et consommés par Flume.

## 10. Intégration des prédictions

Pour faciliter la comparaison entre les valeurs réelles et les prédictions, une table HBase supplémentaire est proposée :

```text
nab_predictions
```

Famille de colonnes proposée : `p`.

| Colonne | Description |
|---|---|
| `p:score` | Score d'anomalie |
| `p:prediction` | Prédiction finale |

La clé de ligne proposée est identique à celle de `nab_metrics` :

```text
series_id#timestamp
```

Cette organisation permettra de rapprocher les données réelles et les résultats du modèle.

La création de cette table et son utilisation devront être validées ensemble avant l'intégration.

## 11. Répartition du travail

### Personne A — Ingestion et stockage

- Préparation du simulateur Python.
- Configuration Kafka.
- Configuration Flume.
- Création et alimentation de la table HBase.
- Préparation de la visualisation dans Zeppelin.

### Personne B — Machine Learning et Streaming

- Lecture de l'historique depuis HBase.
- Prétraitement des données avec Spark.
- Entraînement et évaluation des modèles Spark ML.
- Sélection et sauvegarde du meilleur modèle.
- Développement de l'application Spark Streaming.
- Production des prédictions en temps réel.

### Travail commun

- Intégration des deux parties.
- Comparaison des résultats réels et prédits.
- Visualisation dans Zeppelin.
- Tests de bout en bout et démonstration.

---

## 12. Remarque importante

La table `nab_metrics` contient l'historique chargé par la personne A. Il n'est donc pas nécessaire de relancer le chargement historique si les données sont déjà présentes dans l'environnement HBase.

La priorité de la personne B est de récupérer cet historique et de commencer le travail de prétraitement et de modélisation.

Pour toute modification du schéma des messages, de la table ou des clés de lignes, il est nécessaire de se coordonner avec la personne A.