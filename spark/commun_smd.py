from __future__ import annotations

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


# ---------------------------------------------------------------------------
# Détecteur temporel par machine (amélioration des scores SMD)
#
# Trois constats ont guidé la conception :
#   1. chaque serveur SMD a son propre régime de fonctionnement (m4 vaut 0 sur
#      machine-1-1, 0.97 sur machine-1-3) : un modèle global appris à 95 % sur
#      machine-1-1 voit donc les autres machines comme anormales ;
#   2. les anomalies SMD sont des segments courts (3 à 77 points) et se voient
#      dans la dynamique (variance, dérive) plus que dans une valeur isolée ;
#   3. un point isolé très haut est souvent du bruit : lisser le score sur
#      quelques pas réduit fortement les fausses alertes.
# ---------------------------------------------------------------------------
FENETRE_SMD = 10      # fenêtre des statistiques glissantes (moyenne, écart-type)
LISSAGE_SMD = 5       # lissage causal du score final
K_VOISINS = 10
N_ARBRES = 200
MAX_LIGNES_APPRENTISSAGE = 6000
COMPOSANTES = ("iforest", "knn", "zscore")


def features_temporelles(x: np.ndarray, contexte: np.ndarray | None = None) -> np.ndarray:
    """[valeur brute | moyenne glissante | écart-type glissant] (fenêtre causale).

    `contexte` = derniers points déjà vus de la même machine (flux), de sorte que
    le calcul en streaming donne exactement le même résultat qu'en batch.
    """
    import pandas as pd

    x = np.nan_to_num(np.asarray(x, dtype=float))
    n_ctx = 0
    if contexte is not None and len(contexte):
        x_all = np.vstack([np.nan_to_num(np.asarray(contexte, dtype=float)), x])
        n_ctx = len(contexte)
    else:
        x_all = x
    roll = pd.DataFrame(x_all).rolling(FENETRE_SMD, min_periods=1)
    feats = np.hstack([x_all, roll.mean().to_numpy(), roll.std().fillna(0.0).to_numpy()])
    return feats[n_ctx:]


def _lisser_causal(s: np.ndarray, contexte: np.ndarray | None = None) -> np.ndarray:
    import pandas as pd

    n_ctx = 0 if contexte is None else len(contexte)
    serie = np.concatenate([contexte, s]) if n_ctx else s
    return pd.Series(serie).rolling(LISSAGE_SMD, min_periods=1).mean().to_numpy()[n_ctx:]


class DetecteurMachine:
    """Modèle d'une machine : IsolationForest + kNN + z-score max sur features temporelles.

    Chaque composante est normalisée par son quantile 99 % sur des données saines
    non vues à l'apprentissage, puis les trois sont moyennées : un score de 1.0
    correspond à « aussi extrême que les 1 % de points normaux les plus extrêmes ».
    """

    def __init__(self, seed: int = 42):
        self.seed = seed

    def fit(self, series_normales: list[np.ndarray]) -> "DetecteurMachine":
        from sklearn.ensemble import IsolationForest
        from sklearn.neighbors import NearestNeighbors

        # features calculées segment par segment (pas de fenêtre à cheval sur deux périodes)
        feats = np.vstack([features_temporelles(s) for s in series_normales])
        self.mu_ = np.median(feats, axis=0)
        sd = np.std(feats, axis=0)
        self.sd_ = np.where(sd < 1e-4, 1.0, sd)
        z = (feats - self.mu_) / self.sd_

        pas = max(1, len(z) // MAX_LIGNES_APPRENTISSAGE)
        z = z[::pas]
        fit_z, ref_z = z[0::2], z[1::2]  # lignes paires : apprentissage ; impaires : calibrage
        self.iforest_ = IsolationForest(
            n_estimators=N_ARBRES, random_state=self.seed, n_jobs=1
        ).fit(fit_z)
        self.knn_ = NearestNeighbors(n_neighbors=K_VOISINS).fit(fit_z)
        brut = self._composantes_brutes(ref_z)
        self.ref_ = {k: float(max(np.quantile(v, 0.99), 1e-9)) for k, v in brut.items()}
        return self

    def _composantes_brutes(self, z: np.ndarray) -> dict:
        top5 = np.sort(np.abs(z), axis=1)[:, -5:]
        return {
            "iforest": -self.iforest_.score_samples(z),
            "knn": self.knn_.kneighbors(z)[0][:, -1],
            "zscore": np.sqrt(np.mean(top5 ** 2, axis=1)),
        }

    def composantes(self, x: np.ndarray, contexte: np.ndarray | None = None) -> dict:
        """Scores normalisés (non lissés) de chaque composante pour les lignes de x."""
        z = (features_temporelles(x, contexte) - self.mu_) / self.sd_
        brut = self._composantes_brutes(z)
        return {k: v / self.ref_[k] for k, v in brut.items()}

    def score(self, x: np.ndarray, contexte_x=None, contexte_score=None, composante: str | None = None):
        """Score final lissé. Renvoie (score, score_brut_non_lisse)."""
        comp = self.composantes(x, contexte_x)
        brut = comp[composante] if composante else np.mean([comp[k] for k in COMPOSANTES], axis=0)
        return _lisser_causal(brut, contexte_score), brut


class ScoreurFlux:
    """Applique les DetecteurMachine à un flux Kafka (état par machine conservé entre micro-batchs)."""

    def __init__(self, detecteurs: dict, defaut: str = "__global__", composante: str | None = None):
        self.detecteurs = detecteurs
        self.defaut = defaut
        self.composante = composante
        self.tampon_x: dict = {}
        self.tampon_s: dict = {}

    def scorer(self, pdf):
        import pandas as pd

        pdf = pdf.sort_values(["machine", "step"]).reset_index(drop=True)
        scores = np.zeros(len(pdf))
        for machine, idx in pdf.groupby("machine").indices.items():
            det = self.detecteurs.get(machine, self.detecteurs[self.defaut])
            x = pdf.loc[idx, SMD_FEATURES].to_numpy(dtype=float)
            ctx_x = self.tampon_x.get(machine)
            ctx_s = self.tampon_s.get(machine)
            s, brut = det.score(x, ctx_x, ctx_s, self.composante)
            scores[idx] = s
            xs = np.nan_to_num(x) if ctx_x is None else np.vstack([ctx_x, np.nan_to_num(x)])
            self.tampon_x[machine] = xs[-(FENETRE_SMD - 1):]
            bs = brut if ctx_s is None else np.concatenate([ctx_s, brut])
            self.tampon_s[machine] = bs[-(LISSAGE_SMD - 1):]
        pdf["score"] = scores
        return pdf


def scorer_serie_machine(det: DetecteurMachine, serie_x: np.ndarray, contexte_x=None, composante=None) -> np.ndarray:
    """Score d'une série ordonnée d'une machine (utilisé à l'évaluation batch)."""
    return det.score(serie_x, contexte_x, None, composante)[0]
