# Projet NAB ÔÇö Ingestion et stockage des donn├®es

## 1. Pr├®sentation

Ce d├®p├┤t contient la partie ingestion et stockage du projet Big Data Avanc├®e, r├®alis├® dans le cadre du travail en bin├┤me ├á l'ENSA El Jadida.

L'objectif est de construire un pipeline permettant de collecter des m├®triques issues du dataset NAB, de les transmettre via Kafka et Flume, puis de les stocker dans HBase.

Cette partie fournit ├á la personne charg├®e du Machine Learning l'historique n├®cessaire pour effectuer le pr├®traitement, entra├«ner et ├®valuer les mod├¿les Spark ML.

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
Pr├®traitement et entra├«nement Spark ML
    |
    v
Spark Streaming et pr├®dictions
```

## 3. Technologies utilis├®es

- Python : lecture des fichiers CSV et g├®n├®ration des ├®v├®nements.
- Apache Kafka : transport des ├®v├®nements.
- Apache Flume : ingestion des messages.
- Apache HBase : stockage de l'historique.
- Apache Spark : exploitation des donn├®es et Machine Learning.

## 4. Organisation des donn├®es du simulateur

Les donn├®es utilis├®es par le simulateur sont organis├®es dans le dossier `data/` :

```text
data/
Ôö£ÔöÇÔöÇ train/
Ôöé   Ôö£ÔöÇÔöÇ cpu_utilization_asg_misconfiguration.csv
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_5f5553.csv
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_24ae8d.csv
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_77c1ca.csv
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_825cc2.csv
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_ac20cd.csv
Ôöé   Ôö£ÔöÇÔöÇ rds_cpu_utilization_cc0c53.csv
Ôöé   ÔööÔöÇÔöÇ rds_cpu_utilization_e47b3b.csv
Ôö£ÔöÇÔöÇ stream/
Ôöé   Ôö£ÔöÇÔöÇ ec2_cpu_utilization_53ea38.csv
Ôöé   ÔööÔöÇÔöÇ ec2_cpu_utilization_fe7f93.csv
ÔööÔöÇÔöÇ combined_windows.json
```

Le dossier `train/` contient les s├®ries utilis├®es pour l'ingestion des donn├®es historiques.

Le dossier `stream/` contient les s├®ries r├®serv├®es ├á la simulation des nouvelles donn├®es en temps r├®el.

Le fichier `combined_windows.json` contient les fen├¬tres temporelles des anomalies associ├®es aux diff├®rentes s├®ries. Il est utilis├® par le simulateur pour attribuer automatiquement un label ├á chaque mesure.

## 5. Fonctionnement du simulateur Python

Le fichier `producteur.py` lit les fichiers CSV et transforme chaque mesure en ├®v├®nement JSON.

Chaque ├®v├®nement contient les informations suivantes :

| Champ | Description |
|---|---|
| `rowkey` | Identifiant unique compos├® de `series_id#timestamp` |
| `series_id` | Identifiant de la s├®rie |
| `timestamp` | Date et heure de la mesure |
| `value` | Valeur de la m├®trique |
| `label` | 1 si la mesure appartient ├á une fen├¬tre d'anomalie, sinon 0 |

Exemple de message g├®n├®r├® :

```json
{
  "rowkey": "ec2_cpu_utilization_fe7f93#2014-04-16 02:19:00",
  "series_id": "ec2_cpu_utilization_fe7f93",
  "timestamp": "2014-04-16 02:19:00",
  "value": 12.5,
  "label": 0
}
```

Le message est ensuite envoy├® vers le topic Kafka `metrics_nab`, avec `series_id` comme cl├® Kafka.

### Modes d'ex├®cution

Le simulateur propose trois modes :

| Mode | Fonctionnement |
|---|---|
| `train` | Rejoue les fichiers CSV du dossier `data/train/` |
| `stream` | Rejoue les fichiers CSV du dossier `data/stream/` |
| `all` | Rejoue les s├®ries des deux dossiers |

Ex├®cuter l'ingestion historique :

```powershell
python -W ignore producteur.py --mode train
```

Lancer la simulation des donn├®es en streaming :

```powershell
python -W ignore producteur.py --mode stream --delay 0.1 --limit 100
```

Cette commande envoie au maximum 100 points par s├®rie, avec une pause de 0,1 seconde entre deux messages d'une m├¬me s├®rie.

Pour tester le simulateur sans envoyer de messages ├á Kafka :

```powershell
python producteur.py --mode stream --limit 5 --dry-run
```

Cette option affiche les ├®v├®nements JSON g├®n├®r├®s dans le terminal.

**Remarque :** le simulateur utilise par d├®faut `localhost:29092` pour se connecter ├á Kafka depuis la machine h├┤te. Cette adresse peut ├¬tre modifi├®e avec l'option `--bootstrap`.

## 6. Acc├®der ├á l'infrastructure

### Pr├®requis

- Docker Desktop install├® et d├®marr├®.
- Git install├®.
- Le d├®p├┤t du projet clon├® localement.

Cloner le projet :

```powershell
git clone https://github.com/ItsFluFFy01/nab-bigdata-platform
cd nab-bigdata-platform
```

D├®marrer l'infrastructure :

```powershell
docker compose up -d
```

V├®rifier l'├®tat des conteneurs :

```powershell
docker compose ps
```

Les services Kafka, Flume et HBase doivent ├¬tre d├®marr├®s.

## 7. Acc├®der ├á HBase

La table contenant l'historique des m├®triques est :

**Nom de la table :** `nab_metrics`

**Famille de colonnes :** `m`

| Colonne | Description |
|---|---|
| `m:value` | Valeur de la m├®trique |
| `m:label` | Label r├®el de la donn├®e |

**Format de la Row Key :**

```text
series_id#timestamp
```

### 7.1 Ouvrir HBase Shell

Identifier d'abord le nom du service HBase :

```powershell
docker compose ps
```

Puis ouvrir le shell HBase en rempla├ºant `<service_hbase>` par le nom r├®el du service :

```powershell
docker compose exec <service_hbase> hbase shell
```

### 7.2 V├®rifier la table

```ruby
list
describe 'nab_metrics'
```

### 7.3 Consulter les donn├®es

Afficher les 10 premi├¿res lignes :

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

Afficher une s├®rie sp├®cifique :

```ruby
scan 'nab_metrics', {
  ROWPREFIXFILTER => 'ec2_cpu_utilization_825cc2#',
  LIMIT => 10
}
```

R├®cup├®rer une ligne pr├®cise :

```ruby
get 'nab_metrics', 'ROW_KEY_EXACTE'
```

Remplacer `ROW_KEY_EXACTE` par une cl├® r├®ellement obtenue avec la commande `scan`.

### 7.4 V├®rifier le volume des donn├®es

```ruby
count 'nab_metrics'
```

Dernier comptage observ├® :

```text
46474 row(s)
```

Temps d'ex├®cution observ├® : environ 2,3 secondes.

Ce nombre correspond au dernier test r├®alis├® et peut ├®voluer si de nouvelles donn├®es sont ajout├®es.

## 8. Informations pour la partie Machine Learning

### 8.1 Acc├¿s ├á l'historique

La personne B doit exploiter les donn├®es stock├®es dans `nab_metrics` pour construire son jeu d'entra├«nement.

Les informations disponibles sont :

- L'identifiant de la s├®rie dans la Row Key.
- Le timestamp dans la Row Key.
- La valeur de la m├®trique dans `m:value`.
- Le label r├®el dans `m:label`.

Les valeurs HBase sont stock├®es sous forme de texte. Il faudra donc convertir les valeurs num├®riques et les labels vers les types adapt├®s avant le pr├®traitement.

### 8.2 Lecture depuis Spark

L'objectif est de charger les donn├®es HBase dans un DataFrame Spark.

Deux possibilit├®s sont envisageables :

**Option 1 ÔÇö Connecteur Spark-HBase**

Utiliser un connecteur compatible avec les versions de Spark et HBase install├®es pour lire directement la table.

**Option 2 ÔÇö Export des donn├®es**

Exporter les donn├®es HBase vers un fichier CSV ou Parquet, puis les charger dans Spark :

```python
df = spark.read.csv(
    "data/nab_metrics.csv",
    header=True,
    inferSchema=True
)

df.show(10)
df.printSchema()
```

Cette deuxi├¿me m├®thode peut servir de solution interm├®diaire si le connecteur Spark-HBase pose des probl├¿mes de compatibilit├®.

**Remarque :** la lecture directe depuis Spark et la proc├®dure d'export restent ├á configurer. Le shell HBase permet d├®j├á de v├®rifier et de consulter les donn├®es, mais ne constitue pas ├á lui seul l'int├®gration Spark.

### 8.3 Travail attendu sur les donn├®es

├Ç partir de l'historique r├®cup├®r├®, la personne B pourra :

1. Pr├®parer et nettoyer les donn├®es.
2. Convertir les types des colonnes.
3. Construire les features n├®cessaires.
4. S├®parer les donn├®es d'entra├«nement et de test.
5. Entra├«ner plusieurs mod├¿les Spark ML.
6. Comparer les performances avec les m├®triques adapt├®es.
7. S├®lectionner et sauvegarder le meilleur mod├¿le.

## 9. Configuration Kafka

Le topic utilis├® pour l'ingestion est :

```text
metrics_nab
```

Adresses de connexion :

| Environnement | Adresse |
|---|---|
| Depuis un conteneur Docker | `kafka:9092` |
| Depuis la machine h├┤te | `localhost:29092` |

Les messages sont produits par le simulateur Python et consomm├®s par Flume.

## 10. Int├®gration des pr├®dictions

Pour faciliter la comparaison entre les valeurs r├®elles et les pr├®dictions, une table HBase suppl├®mentaire est propos├®e :

```text
nab_predictions
```

Famille de colonnes propos├®e : `p`.

| Colonne | Description |
|---|---|
| `p:score` | Score d'anomalie |
| `p:prediction` | Pr├®diction finale |

La cl├® de ligne propos├®e est identique ├á celle de `nab_metrics` :

```text
series_id#timestamp
```

Cette organisation permettra de rapprocher les donn├®es r├®elles et les r├®sultats du mod├¿le.

La cr├®ation de cette table et son utilisation devront ├¬tre valid├®es ensemble avant l'int├®gration.

## 11. R├®partition du travail

### Personne A ÔÇö Ingestion et stockage

- Pr├®paration du simulateur Python.
- Configuration Kafka.
- Configuration Flume.
- Cr├®ation et alimentation de la table HBase.
- Pr├®paration de la visualisation dans Zeppelin.

### Personne B ÔÇö Machine Learning et Streaming

- Lecture de l'historique depuis HBase.
- Pr├®traitement des donn├®es avec Spark.
- Entra├«nement et ├®valuation des mod├¿les Spark ML.
- S├®lection et sauvegarde du meilleur mod├¿le.
- D├®veloppement de l'application Spark Streaming.
- Production des pr├®dictions en temps r├®el.

### Travail commun

- Int├®gration des deux parties.
- Comparaison des r├®sultats r├®els et pr├®dits.
- Visualisation dans Zeppelin.
- Tests de bout en bout et d├®monstration.

---

## 12. Remarque importante

La table `nab_metrics` contient l'historique charg├® par la personne A. Il n'est donc pas n├®cessaire de relancer le chargement historique si les donn├®es sont d├®j├á pr├®sentes dans l'environnement HBase.

La priorit├® de la personne B est de r├®cup├®rer cet historique et de commencer le travail de pr├®traitement et de mod├®lisation.

Pour toute modification du sch├®ma des messages, de la table ou des cl├®s de lignes, il est n├®cessaire de se coordonner avec la personne A.
