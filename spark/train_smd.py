import json
from pathlib import Path
import joblib
import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score
from commun_smd import SMD_FEATURES, calculer_stats_normalisation, scorer_smd

APP_DIR = Path(__file__).resolve().parent
DATA_HIST = APP_DIR / "data" / "smd_historique.csv"
DATA_EVAL = APP_DIR / "data" / "smd_eval.csv"
MODEL_DIR = APP_DIR / "modeles_smd"


def main():
    if not DATA_HIST.exists():
        raise FileNotFoundError(f"Export HBase introuvable : {DATA_HIST}. Exécutez export_smd.py d'abord.")

    df_hist = pd.read_csv(DATA_HIST)
    if df_hist.empty:
        raise ValueError("smd_historique.csv est vide.")

    spark = (
        SparkSession.builder.appName("smd-train")
        .master("local[2]")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    normal = df_hist[df_hist["label"] == 0]
    if normal.empty:
        normal = df_hist
    if len(normal) > 25000:
        normal = normal.sample(n=25000, random_state=42)

    stats = calculer_stats_normalisation(normal)

    # Lecture directe JVM du CSV pour éviter la sérialisation Py4J ligne par ligne
    csv_fields = [
        StructField("rowkey", StringType(), True),
        StructField("machine", StringType(), True),
        StructField("step", IntegerType(), True),
    ]
    csv_fields.extend(StructField(m, DoubleType(), True) for m in SMD_FEATURES)
    csv_fields.append(StructField("label", IntegerType(), True))
    csv_schema = StructType(csv_fields)

    sdf_all = spark.read.csv(str(DATA_HIST), header=True, schema=csv_schema).na.fill(0.0, subset=SMD_FEATURES)
    sdf = sdf_all.filter(col("label") == 0).select(*SMD_FEATURES).limit(25000).cache()
    if sdf.count() == 0:
        sdf = sdf_all.select(*SMD_FEATURES).limit(25000).cache()

    kmeans = Pipeline(stages=[
        VectorAssembler(inputCols=SMD_FEATURES, outputCol="v"),
        StandardScaler(inputCol="v", outputCol="x", withMean=True, withStd=True),
        KMeans(featuresCol="x", k=8, maxIter=15, seed=42),
    ]).fit(sdf)

    pca_model = Pipeline(stages=[
        VectorAssembler(inputCols=SMD_FEATURES, outputCol="v"),
        StandardScaler(inputCol="v", outputCol="x", withMean=True, withStd=True),
        PCA(k=10, inputCol="x", outputCol="pca_features"),
    ]).fit(sdf)

    iforest = IsolationForest(n_estimators=150, random_state=42, n_jobs=1).fit(
        normal[SMD_FEATURES].fillna(0.0).to_numpy()
    )

    modeles = {
        "zscore_max": None,
        "kmeans": kmeans,
        "pca_reconstruction": pca_model,
        "isolation_forest": iforest,
    }

    if DATA_EVAL.exists():
        df_eval = pd.read_csv(DATA_EVAL)
    else:
        df_eval = df_hist

    has_pos = not df_eval.empty and df_eval["label"].nunique() >= 2
    if has_pos:
        val_parts, test_parts = [], []
        for _, g in df_eval.groupby("machine"):
            g = g.sort_values("step")
            mid = len(g) // 2
            val_parts.append(g.iloc[:mid])
            test_parts.append(g.iloc[mid:])
        val = pd.concat(val_parts, ignore_index=True)
        test = pd.concat(test_parts, ignore_index=True)
        if val["label"].nunique() < 2 or test["label"].nunique() < 2:
            val = df_eval.iloc[::2].reset_index(drop=True)
            test = df_eval.iloc[1::2].reset_index(drop=True)
    else:
        val, test = df_hist, df_hist

    resultats = []
    for nom, modele in modeles.items():
        s_val = scorer_smd(spark, nom, modele, val, stats=stats)
        if has_pos and val["label"].nunique() >= 2:
            seuils = np.quantile(s_val, np.linspace(0.60, 0.995, 160))
            f1_vals = [f1_score(val["label"], s_val > s, zero_division=0) for s in seuils]
            best_i = int(np.argmax(f1_vals))
            seuil_opt = float(seuils[best_i])
            f1_v = float(f1_vals[best_i])
            s_test = scorer_smd(spark, nom, modele, test, stats=stats)
            pred = s_test > seuil_opt
            prec = float(precision_score(test["label"], pred, zero_division=0))
            rec = float(recall_score(test["label"], pred, zero_division=0))
            f1_t = float(f1_score(test["label"], pred, zero_division=0))
            auc_t = float(roc_auc_score(test["label"], s_test)) if test["label"].nunique() >= 2 else 0.5
        else:
            seuil_opt = float(np.quantile(s_val, 0.98))
            f1_v = prec = rec = f1_t = 0.0
            auc_t = 0.5

        resultats.append({
            "modele": nom,
            "seuil": seuil_opt,
            "f1_val": f1_v,
            "precision": prec,
            "rappel": rec,
            "f1": f1_t,
            "auc": auc_t,
        })

    tableau = pd.DataFrame(resultats)
    print(tableau.to_string(index=False))

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    tableau.to_csv(MODEL_DIR / "comparaison.csv", index=False)
    with open(MODEL_DIR / "stats.json", "w") as f:
        json.dump(stats, f)

    candidats = tableau[tableau["modele"] != "zscore_max"]
    best = candidats.sort_values(["f1_val", "auc"]).iloc[-1]
    nom_best = str(best["modele"])
    if nom_best == "isolation_forest":
        joblib.dump(iforest, MODEL_DIR / "iforest.joblib")
    else:
        modeles[nom_best].write().overwrite().save(str(MODEL_DIR / "pipeline"))

    with open(MODEL_DIR / "config.json", "w") as f:
        json.dump(
            {
                "modele": nom_best,
                "seuil": float(best["seuil"]),
                "train_rows": int(len(normal)),
                "machines": sorted(df_hist["machine"].unique().tolist()),
            },
            f,
            indent=2,
        )
    print("Modèle SMD retenu :", nom_best)
    spark.stop()


if __name__ == "__main__":
    main()
