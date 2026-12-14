import json
import os
from pathlib import Path
import joblib
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_json, struct
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from commun_smd import SMD_FEATURES, ScoreurFlux, scorer_smd

APP_DIR = Path(__file__).resolve().parent
MODEL_DIR = APP_DIR / "modeles_smd"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

spark = (
    SparkSession.builder.appName("smd-streaming")
    .master("local[2]")
    .config("spark.driver.memory", "512m")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

with open(MODEL_DIR / "config.json") as f:
    config = json.load(f)
with open(MODEL_DIR / "stats.json") as f:
    stats = json.load(f)

nom, seuil = config["modele"], float(config["seuil"])
scoreur_flux = None
modele = None
if config.get("type") == "temporel":
    # état par machine (fenêtre glissante + lissage) conservé d'un micro-batch à l'autre
    scoreur_flux = ScoreurFlux(joblib.load(MODEL_DIR / "detecteurs.joblib"), composante=config.get("composante"))
elif nom == "isolation_forest":
    modele = joblib.load(MODEL_DIR / "iforest.joblib")
else:
    modele = PipelineModel.load(str(MODEL_DIR / "pipeline"))

SORTIE = ["rowkey", "machine", "step", "label", "prediction", "score"]


def traiter(batch, batch_id):
    pdf = batch.toPandas()
    if pdf.empty:
        return
    pdf = pdf.dropna(subset=["rowkey", "machine"])
    if pdf.empty:
        return
    if scoreur_flux is not None:
        pdf["step"] = pd.to_numeric(pdf["step"], errors="coerce").fillna(0).astype(int)
        pdf = scoreur_flux.scorer(pdf)
    else:
        pdf["score"] = scorer_smd(spark, nom, modele, pdf, stats=stats).astype(float)
    pdf["prediction"] = (pdf["score"] > seuil).astype(int)
    pdf["label"] = pd.to_numeric(pdf["label"], errors="coerce").fillna(0).astype(int)
    pdf["step"] = pd.to_numeric(pdf["step"], errors="coerce").fillna(0).astype(int)

    (
        spark.createDataFrame(pdf[SORTIE])
        .select(col("machine").alias("key"), to_json(struct(*SORTIE)).alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", "predictions_smd")
        .save()
    )
    print(f"SMD batch {batch_id} : {len(pdf)} prédictions, {int(pdf['prediction'].sum())} alertes")


fields = [
    StructField("rowkey", StringType(), True),
    StructField("machine", StringType(), True),
    StructField("step", IntegerType(), True),
]
fields.extend(StructField(m, DoubleType(), True) for m in SMD_FEATURES)
fields.append(StructField("label", IntegerType(), True))
schema = StructType(fields)

flux = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "metrics_smd")
    .option("startingOffsets", "latest")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("e"))
    .select("e.*")
)

(
    flux.writeStream.foreachBatch(traiter)
    .option("checkpointLocation", "/tmp/chk_smd")
    .trigger(processingTime="3 seconds")
    .start()
    .awaitTermination()
)
