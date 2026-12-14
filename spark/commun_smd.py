import numpy as np

SMD_FEATURES = [f"m{i}" for i in range(38)]


def calculer_stats_normalisation(pdf):
    """Retourne moyenne et écart-type par métrique sur les données normales."""
    x = pdf[SMD_FEATURES].to_numpy(dtype=float)
    moy = np.nanmean(x, axis=0)
    std = np.clip(np.nanstd(x, axis=0), 1e-4, None)
    return {"mean": moy.tolist(), "std": std.tolist()}


def _scale_from_pipeline(modele, x_raw: np.ndarray) -> np.ndarray:
    """Applique la normalisation exacte du StandardScalerModel Spark ML."""
    scaler = modele.stages[1]
    mean = scaler.mean.toArray()
    std = np.where(scaler.std.toArray() > 0, scaler.std.toArray(), 1.0)
    return (x_raw - mean) / std


def scorer_smd(spark, nom, modele, pdf, stats=None):
    """Calcule un score d'anomalie multivarié (plus élevé = plus anormal)."""
    x_raw = pdf[SMD_FEATURES].fillna(0.0).to_numpy(dtype=float)

    if nom == "zscore_max":
        moy = np.array(stats["mean"], dtype=float)
        std = np.array(stats["std"], dtype=float)
        z = np.abs((x_raw - moy) / std)
        top5 = np.sort(z, axis=1)[:, -5:]
        return np.sqrt(np.mean(top5 ** 2, axis=1))

    if nom == "isolation_forest":
        return -modele.score_samples(x_raw)

    x_scaled = _scale_from_pipeline(modele, x_raw)

    if nom == "kmeans":
        centres = np.array(modele.stages[-1].clusterCenters())
        return np.linalg.norm(x_scaled[:, None, :] - centres[None, :, :], axis=2).min(axis=1)

    if nom == "pca_reconstruction":
        pc = modele.stages[-1].pc.toArray()  # (38, k)
        proj = x_scaled @ pc
        rec = proj @ pc.T
        return np.linalg.norm(x_scaled - rec, axis=1)

    raise ValueError(f"Modèle SMD inconnu: {nom}")
