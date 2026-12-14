import json
import os
from pathlib import Path
import joblib
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct
from commun import FENETRE, ajouter_features, scorer

APP_DIR = Path(__file__).resolve().parent
MODEL_DIR = APP_DIR / "modeles"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
spark = (SparkSession.builder.appName("nab-streaming").master("local[2]")
         .config("spark.driver.memory", "512m")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

with open(MODEL_DIR / "config.json") as f:
    config = json.load(f)
nom, seuil = config["modele"], config["seuil"]
if nom == "isolation_forest":
    modele = joblib.load(MODEL_DIR / "iforest.joblib")
else:
    modele = PipelineModel.load(str(MODEL_DIR / "pipeline"))

SORTIE = ["rowkey", "series_id", "timestamp", "value", "label", "prediction", "score"]
historiques = {}


def traiter(batch, batch_id):
    nouveaux = batch.toPandas().dropna()
    prets = []
    for sid, g in nouveaux.groupby("series_id"):
        g = g.sort_values("timestamp").assign(nouveau=True)
        if sid in historiques:
            g = pd.concat([historiques[sid], g], ignore_index=True)
        historiques[sid] = g.tail(FENETRE).assign(nouveau=False)
        f = ajouter_features(g)
        f = f[f["nouveau"].astype(bool)]
        if len(f):
            prets.append(f)
    if not prets:
        return
    res = pd.concat(prets, ignore_index=True)
    res["score"] = scorer(spark, nom, modele, res).astype(float)
    res["prediction"] = (res["score"] > seuil).astype(int)
    res["label"] = res["label"].astype(int)
    (spark.createDataFrame(res[SORTIE])
          .select(col("series_id").alias("key"), to_json(struct(*SORTIE)).alias("value"))
          .write.format("kafka")
          .option("kafka.bootstrap.servers", KAFKA)
          .option("topic", "predictions_nab")
          .save())
    print(f"batch {batch_id} : {len(res)} prédictions, {res['prediction'].sum()} alertes")


schema = "rowkey STRING, series_id STRING, timestamp STRING, value DOUBLE, label INT"
flux = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "metrics_nab")
        .option("startingOffsets", "latest")
        .load()
        .select(from_json(col("value").cast("string"), schema).alias("e"))
        .select("e.*"))

(flux.writeStream.foreachBatch(traiter)
     .option("checkpointLocation", "/tmp/chk_nab")
     .trigger(processingTime="5 seconds")
     .start()
     .awaitTermination())