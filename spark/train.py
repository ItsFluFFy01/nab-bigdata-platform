import json
import os
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import GBTRegressor
from sklearn.ensemble import IsolationForest
from sklearn.metrics import precision_score, recall_score, f1_score, roc_auc_score
from commun import FEATURES, LAGS, ajouter_features, scorer

APP_DIR = Path(__file__).resolve().parent
DATA_PATH = APP_DIR / "data" / "historique.csv"
MODEL_DIR = APP_DIR / "modeles"

spark = (
    SparkSession.builder.appName("nab-train")
    .master("local[2]")
    .config("spark.driver.memory", "512m")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = pd.read_csv(DATA_PATH)
parts = {"train": [], "val": [], "test": []}
for _, serie in df.groupby("series_id"):
    f = ajouter_features(serie.sort_values("timestamp"))
    a, b = int(len(f) * 0.6), int(len(f) * 0.8)
    parts["train"].append(f.iloc[:a])
    parts["val"].append(f.iloc[a:b])
    parts["test"].append(f.iloc[b:])
train, val, test = (pd.concat(parts[k]) for k in ("train", "val", "test"))
normal = train[train["label"] == 0]
sdf = spark.createDataFrame(normal[FEATURES + LAGS])

kmeans = Pipeline(stages=[
    VectorAssembler(inputCols=FEATURES, outputCol="v"),
    StandardScaler(inputCol="v", outputCol="x", withMean=True, withStd=True),
    KMeans(featuresCol="x", k=4, seed=42),
]).fit(sdf)

gbt = Pipeline(stages=[
    VectorAssembler(inputCols=LAGS, outputCol="v"),
    GBTRegressor(featuresCol="v", labelCol="z", maxIter=50, maxDepth=4, seed=42),
]).fit(sdf)

iforest = IsolationForest(n_estimators=200, random_state=42).fit(normal[FEATURES].to_numpy())

modeles = {"zscore": None, "kmeans": kmeans, "erreur_prediction": gbt, "isolation_forest": iforest}
resultats = []
for nom, modele in modeles.items():
    s_val = scorer(spark, nom, modele, val)
    seuils = np.quantile(s_val, np.linspace(0.50, 0.999, 200))
    f1_val = [f1_score(val["label"], s_val > s) for s in seuils]
    i = int(np.argmax(f1_val))
    s_test = scorer(spark, nom, modele, test)
    pred = s_test > seuils[i]
    resultats.append({
        "modele": nom, "seuil": float(seuils[i]), "f1_val": f1_val[i],
        "precision": precision_score(test["label"], pred, zero_division=0),
        "rappel": recall_score(test["label"], pred),
        "f1": f1_score(test["label"], pred),
        "auc": roc_auc_score(test["label"], s_test),
    })

tableau = pd.DataFrame(resultats)
print(tableau.to_string(index=False))
MODEL_DIR.mkdir(parents=True, exist_ok=True)
tableau.to_csv(MODEL_DIR / "comparaison.csv", index=False)

# Le z-score sert de référence : on choisit parmi les trois modèles, sur la validation
best = tableau[tableau["modele"] != "zscore"].sort_values("f1_val").iloc[-1]
nom = best["modele"]
if nom == "isolation_forest":
    joblib.dump(iforest, MODEL_DIR / "iforest.joblib")
else:
    modeles[nom].write().overwrite().save(str(MODEL_DIR / "pipeline"))
with open(MODEL_DIR / "config.json", "w") as fichier:
    json.dump({"modele": nom, "seuil": float(best["seuil"])}, fichier)
print("Modèle retenu :", nom)