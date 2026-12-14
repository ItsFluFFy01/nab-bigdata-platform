import numpy as np

FEATURES = ["z", "delta", "abs_z", "ecart_court"]
LAGS = ["lag1", "lag2", "lag3"]
FENETRE = 48


def ajouter_features(df):
    """df : une seule série, triée dans le temps."""
    df = df.copy()
    passe = df["value"].shift(1)
    fenetre = passe.rolling(FENETRE, min_periods=12)
    moy = fenetre.mean()
    std = fenetre.std().clip(lower=0.01)
    df["z"] = (df["value"] - moy) / std
    df["abs_z"] = df["z"].abs()
    df["delta"] = (df["value"] - passe) / std
    df["ecart_court"] = (df["value"] - passe.rolling(6).mean()) / std
    for k in (1, 2, 3):
        df[f"lag{k}"] = (df["value"].shift(k) - moy) / std
    return df.dropna(subset=FEATURES + LAGS)


def scorer(spark, nom, modele, pdf):
    """Plus le score est grand, plus le point est anormal."""
    if nom == "zscore":
        return pdf["abs_z"].to_numpy()
    if nom == "isolation_forest":
        return -modele.score_samples(pdf[FEATURES].to_numpy())

    res = modele.transform(spark.createDataFrame(pdf[FEATURES + LAGS])).toPandas()
    if nom == "kmeans":
        x = np.array([v.toArray() for v in res["x"]])
        centres = np.array(modele.stages[-1].clusterCenters())
        return np.linalg.norm(x[:, None, :] - centres[None, :, :], axis=2).min(axis=1)
    return (res["z"] - res["prediction"]).abs().to_numpy()   # erreur de prédiction