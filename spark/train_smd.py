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
from sklearn.metrics import average_precision_score, f1_score, precision_score, recall_score, roc_auc_score
from commun_smd import (
    SMD_FEATURES, DetecteurMachine, calculer_stats_normalisation, scorer_smd,
)

APP_DIR = Path(__file__).resolve().parent
DATA_HIST = APP_DIR / "data" / "smd_historique.csv"
DATA_EVAL = APP_DIR / "data" / "smd_eval.csv"
MODEL_DIR = APP_DIR / "modeles_smd"


VARIANTES_TEMPORELLES = {
    "iforest_temporel": "iforest",
    "knn_temporel": "knn",
    "zscore_temporel": "zscore",
    "ensemble_temporel": None,
}


def retirer_chevauchement(df_hist, df_eval):
    """Retire de l'historique les lignes identiques à celles de l'évaluation (fuite de données).

    Dans HBase, la clé est machine#step : rejouer le flux de test (mode test) après l'historique
    (mode train) écrase les lignes d'apprentissage par des lignes de test. Une ligne est retirée
    si sa clé existe dans l'évaluation ET si ses 38 métriques sont identiques.
    """
    if df_eval is None or df_eval.empty:
        return df_hist
    ev = df_eval.set_index("rowkey")[SMD_FEATURES]
    h = df_hist.set_index("rowkey", drop=False)
    communes = h.index.intersection(ev.index)
    if len(communes) == 0:
        return df_hist
    ecart = (h.loc[communes, SMD_FEATURES].to_numpy(float) - ev.loc[communes].to_numpy(float))
    identiques = communes[np.nanmax(np.abs(ecart), axis=1) < 1e-6]
    if len(identiques):
        print(f"[fuite évitée] {len(identiques)} lignes de l'historique sont identiques à l'évaluation : retirées de l'apprentissage")
        par_machine = pd.Series(identiques.str.split("#").str[0]).value_counts().to_dict()
        print("  par machine :", par_machine)
    return df_hist[~df_hist["rowkey"].isin(identiques)].reset_index(drop=True)


MIN_HISTORIQUE = 2000  # en dessous, l'historique d'une machine est jugé insuffisant


def entrainer_detecteurs(df_hist, df_val):
    """Un DetecteurMachine par machine (+ un modèle global de secours).

    Apprentissage sur l'historique sain de la machine UNIQUEMENT : ainsi la validation et le test
    sont tous deux hors échantillon, et le seuil calé sur la validation vaut aussi pour le test.
    (Essayer d'ajouter la validation à l'apprentissage donnait des scores de validation trop
    optimistes, donc un seuil trop bas et trop de fausses alertes sur le test.)
    Seule exception : une machine sans historique suffisant est apprise sur sa période de
    calibrage (lignes label == 0 de la première moitié de l'évaluation).
    """
    segments = {}
    for machine, g in df_hist.groupby("machine"):
        g = g[g["label"] == 0].sort_values("step")
        if len(g) >= 50:
            segments[machine] = [g[SMD_FEATURES].fillna(0.0).to_numpy(dtype=float)]
    tous = [seg for segs in segments.values() for seg in segs]

    if df_val is not None and not df_val.empty:
        for machine, g in df_val.groupby("machine"):
            if sum(len(s) for s in segments.get(machine, [])) >= MIN_HISTORIQUE:
                continue
            g = g[g["label"] == 0].sort_values("step")
            if len(g) >= 50:
                segments.setdefault(machine, []).append(g[SMD_FEATURES].fillna(0.0).to_numpy(dtype=float))

    detecteurs = {m: DetecteurMachine().fit(segs) for m, segs in segments.items()}
    detecteurs["__global__"] = DetecteurMachine().fit(tous or [s for segs in segments.values() for s in segs])
    return detecteurs


def scorer_flux_eval(detecteurs, df_eval, composante):
    """Score chaque machine comme en streaming : série continue val + test, fenêtres causales."""
    out = {}
    for machine, g in df_eval.groupby("machine"):
        g = g.sort_values("step")
        det = detecteurs.get(machine, detecteurs["__global__"])
        s, _ = det.score(g[SMD_FEATURES].fillna(0.0).to_numpy(dtype=float), composante=composante)
        out.update(dict(zip(g["rowkey"], s)))
    return pd.Series(out)


def main():
    if not DATA_HIST.exists():
        raise FileNotFoundError(f"Export HBase introuvable : {DATA_HIST}. Exécutez export_smd.py d'abord.")

    df_hist = pd.read_csv(DATA_HIST)
    if df_hist.empty:
        raise ValueError("smd_historique.csv est vide.")

    if DATA_EVAL.exists():
        df_hist = retirer_chevauchement(df_hist, pd.read_csv(DATA_EVAL))
    if (df_hist["label"] == 1).any():
        print(f"[attention] l'historique contient {int(df_hist['label'].sum())} lignes anormales "
              "(données de test mélangées à l'historique ?) : seules les lignes label == 0 servent à l'apprentissage")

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

    # --- Détecteurs temporels par machine ---
    df_eval_all = df_eval if has_pos else df_hist
    detecteurs = entrainer_detecteurs(df_hist, val if has_pos else None)
    scores_temporels = {
        nom: scorer_flux_eval(detecteurs, df_eval_all, comp) for nom, comp in VARIANTES_TEMPORELLES.items()
    }

    def scorer_df(nom, modele, df):
        if nom in scores_temporels:
            return scores_temporels[nom].loc[df["rowkey"]].to_numpy()
        return scorer_smd(spark, nom, modele, df, stats=stats)

    resultats = []
    for nom, modele in list(modeles.items()) + [(n, None) for n in VARIANTES_TEMPORELLES]:
        s_val = scorer_df(nom, modele, val)
        if has_pos and val["label"].nunique() >= 2:
            seuils = np.quantile(s_val, np.linspace(0.60, 0.995, 160))
            f1_vals = [f1_score(val["label"], s_val > s, zero_division=0) for s in seuils]
            best_i = int(np.argmax(f1_vals))
            seuil_opt = float(seuils[best_i])
            f1_v = float(f1_vals[best_i])
            s_test = scorer_df(nom, modele, test)
            pred = s_test > seuil_opt
            prec = float(precision_score(test["label"], pred, zero_division=0))
            rec = float(recall_score(test["label"], pred, zero_division=0))
            f1_t = float(f1_score(test["label"], pred, zero_division=0))
            auc_t = float(roc_auc_score(test["label"], s_test)) if test["label"].nunique() >= 2 else 0.5
            ap_t = float(average_precision_score(test["label"], s_test)) if test["label"].nunique() >= 2 else 0.0
        else:
            seuil_opt = float(np.quantile(s_val, 0.98))
            f1_v = prec = rec = f1_t = ap_t = 0.0
            auc_t = 0.5

        resultats.append({
            "modele": nom,
            "seuil": seuil_opt,
            "f1_val": f1_v,
            "precision": prec,
            "rappel": rec,
            "f1": f1_t,
            "auc": auc_t,
            "ap": ap_t,
        })

    tableau = pd.DataFrame(resultats)
    print(tableau.to_string(index=False))

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    tableau.to_csv(MODEL_DIR / "comparaison.csv", index=False)
    with open(MODEL_DIR / "stats.json", "w") as f:
        json.dump(stats, f)

    candidats = tableau[tableau["modele"] != "zscore_max"]
    best = candidats.sort_values(["f1_val", "auc"]).iloc[-1]
    # La validation ne compte que quelques dizaines de points anormaux : à F1 de validation
    # comparable (écart < 0.1), on préfère l'ensemble, moins sensible au hasard d'un seul modèle.
    ens = candidats[candidats["modele"] == "ensemble_temporel"]
    if not ens.empty and best["f1_val"] - float(ens.iloc[0]["f1_val"]) < 0.1:
        best = ens.iloc[0]
    nom_best = str(best["modele"])
    config = {
        "modele": nom_best,
        "seuil": float(best["seuil"]),
        "train_rows": int(len(normal)),
        "machines": sorted(df_hist["machine"].unique().tolist()),
    }
    if nom_best in VARIANTES_TEMPORELLES:
        joblib.dump(detecteurs, MODEL_DIR / "detecteurs.joblib")
        config["type"] = "temporel"
        config["composante"] = VARIANTES_TEMPORELLES[nom_best]
        config["machines_modelisees"] = sorted(k for k in detecteurs if k != "__global__")
    elif nom_best == "isolation_forest":
        joblib.dump(iforest, MODEL_DIR / "iforest.joblib")
    else:
        modeles[nom_best].write().overwrite().save(str(MODEL_DIR / "pipeline"))

    with open(MODEL_DIR / "config.json", "w") as f:
        json.dump(config, f, indent=2)
    print("Modèle SMD retenu :", nom_best)
    spark.stop()


if __name__ == "__main__":
    main()