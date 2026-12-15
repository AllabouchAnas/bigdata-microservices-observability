import argparse
import math
import os
import sys
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session, write_gold_hudi


def parse_args():
    parser = argparse.ArgumentParser(description="MLlib KMeans Anomaly Detection & Evaluation")
    parser.add_argument("--model-version", type=str, default="v1", help="Version du modèle sauvegardé dans MinIO")
    parser.add_argument("--k", type=int, default=3, help="Nombre de clusters KMeans")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session("MLlibAnomalyDetection")

    latency_df = spark.read.format("hudi").load("s3a://gold/latency_sla/")
    metrics_df = spark.read.format("hudi").load("s3a://silver/metriques/")
    faults_df = spark.read.format("hudi").load("s3a://silver/fault_events/")

    metrics_1min = (
        metrics_df
        .withColumn("window", F.window(F.col("metric_time"), "1 minute"))
        .groupBy("service", "window")
        .agg(
            F.round(F.avg("cpu_percent"), 2).alias("avg_cpu"),
            F.round(F.avg("memory_mb"), 2).alias("avg_memory_mb"),
            F.round(F.avg("in_flight"), 2).alias("avg_in_flight")
        )
        .withColumn("window_start", F.col("window.start"))
        .drop("window")
    )

    features_df = (
        latency_df
        .join(metrics_1min, on=["service", "window_start"], how="left")
        .fillna({"avg_cpu": 0.0, "avg_memory_mb": 0.0, "avg_in_flight": 0.0})
    )

    active_faults = (
        faults_df
        .filter(F.col("type") != "clear")
        .select(
            F.col("service").alias("f_service"),
            F.col("event_id").alias("fault_event_id"),
            F.col("type").alias("fault_type"),
            F.col("start_time").alias("fault_start"),
            F.col("end_time").alias("fault_end")
        )
    )

    # 1. Ground truth direct (service ciblé par chaos) + détection de cascade temporelle
    labeled_df = (
        features_df
        .join(
            active_faults,
            (features_df["service"] == active_faults["f_service"]) &
            (features_df["window_end"] >= active_faults["fault_start"]) &
            (features_df["window_start"] <= active_faults["fault_end"]),
            how="left"
        )
        .withColumn("is_actual_fault", F.col("fault_event_id").isNotNull())
        .drop("f_service")
    )

    # Fenêtres globales où un chaos était actif (pour ne pas polluer l'entraînement normal par effet domino)
    global_fault_windows = (
        labeled_df
        .filter(F.col("is_actual_fault"))
        .select("window_start")
        .distinct()
        .withColumn("is_chaos_period", F.lit(True))
    )

    labeled_df = (
        labeled_df
        .join(global_fault_windows, on="window_start", how="left")
        .fillna({"is_chaos_period": False})
    )

    # 2. Entraîner KMeans uniquement sur les fenêtres hors période de chaos
    normal_df = labeled_df.filter(~F.col("is_chaos_period"))
    if normal_df.count() < args.k:
        normal_df = labeled_df.filter(~F.col("is_actual_fault"))
    if normal_df.count() < 1:
        normal_df = labeled_df

    feature_cols = ["avg_ms", "p95_ms", "error_rate", "request_count", "avg_cpu", "avg_memory_mb"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features", handleInvalid="skip")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
    kmeans = KMeans(k=min(args.k, max(1, normal_df.count())), seed=42, featuresCol="features")

    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(normal_df)

    model_path = f"s3a://models/anomaly/{args.model_version}"
    model.write().overwrite().save(model_path)

    # 3. Score KMeans (distance euclidienne au centroïde)
    centers = model.stages[-1].clusterCenters()

    def dist_to_center(features, prediction):
        center = centers[int(prediction)]
        return float(math.sqrt(sum((float(x) - float(c)) ** 2 for x, c in zip(features, center))))

    dist_udf = F.udf(dist_to_center, DoubleType())

    normal_scored = (
        model.transform(normal_df)
        .withColumn("anomaly_score", dist_udf(F.col("features"), F.col("prediction")))
    )
    max_normal_dist = normal_scored.select(F.max("anomaly_score")).collect()[0][0] or 1.5
    anomaly_threshold = float(max_normal_dist) * 1.15  # Marge de 15% au-dessus du maximum normal

    scored_df = (
        model.transform(labeled_df)
        .withColumn("anomaly_score", F.round(dist_udf(F.col("features"), F.col("prediction")), 4))
        .withColumn("kmeans_anomaly", F.col("anomaly_score") > anomaly_threshold)
    )

    # 4. Baseline Z-score PAR SERVICE (et non global)
    service_stats = (
        normal_df
        .groupBy("service")
        .agg(
            F.avg("p95_ms").alias("svc_mean_p95"),
            F.stddev("p95_ms").alias("svc_std_p95")
        )
    )

    scored_df = (
        scored_df
        .join(service_stats, on="service", how="left")
        .withColumn(
            "z_score_p95",
            F.round(
                (F.col("p95_ms") - F.coalesce(F.col("svc_mean_p95"), F.lit(0.0))) /
                F.when(F.col("svc_std_p95").isNull() | (F.col("svc_std_p95") == 0), F.lit(50.0))
                 .otherwise(F.col("svc_std_p95")),
                4
            )
        )
        .withColumn("zscore_anomaly", F.abs(F.col("z_score_p95")) > 2.5)
    )

    # 5. Évaluation Precision / Recall / Detection Delay vs Ground Truth
    evaluation = {"model_version": args.model_version}

    def print_metrics(name, pred_col, prefix):
        tp = scored_df.filter(F.col(pred_col) & F.col("is_actual_fault")).count()
        fp = scored_df.filter(F.col(pred_col) & ~F.col("is_actual_fault")).count()
        fn = scored_df.filter(~F.col(pred_col) & F.col("is_actual_fault")).count()
        precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
        evaluation.update({
            f"{prefix}_true_positive": tp,
            f"{prefix}_false_positive": fp,
            f"{prefix}_false_negative": fn,
            f"{prefix}_precision": precision,
            f"{prefix}_recall": recall,
            f"{prefix}_f1": f1,
        })
        print(f"[{name}] TP={tp}, FP={fp}, FN={fn} | Precision={precision:.2f}, Recall={recall:.2f}")

    print("\n========== GROUND TRUTH EVALUATION ==========")
    print(f"Seuil distance KMeans = {anomaly_threshold:.4f}")
    print_metrics("MLlib KMeans", "kmeans_anomaly", "kmeans")
    print_metrics("Z-Score Baseline (per-service)", "zscore_anomaly", "zscore")

    delay_df = (
        scored_df
        .filter(F.col("kmeans_anomaly") & F.col("is_actual_fault"))
        .withColumn("delay_s", F.unix_timestamp("window_end") - F.unix_timestamp("fault_start"))
    )
    if delay_df.count() > 0:
        avg_delay = delay_df.select(F.avg("delay_s")).collect()[0][0]
        print(f"Délai moyen de détection KMeans : {avg_delay:.1f} secondes")
        evaluation["kmeans_detection_delay_seconds"] = float(avg_delay)
    else:
        evaluation["kmeans_detection_delay_seconds"] = None

    evaluation_df = spark.createDataFrame([evaluation])
    evaluation_path = f"s3a://models/anomaly/evaluations/{args.model_version}"
    evaluation_df.coalesce(1).write.mode("overwrite").json(evaluation_path)
    print(f"Model evaluation metadata saved to {evaluation_path}")

    anomalies_out = (
        scored_df
        .filter(F.col("kmeans_anomaly") | F.col("zscore_anomaly"))
        .select(
            F.concat_ws("||", F.col("service"), F.col("window_start").cast("string")).alias("anomaly_id"),
            "service",
            "event_date",
            "window_start",
            "window_end",
            "p95_ms",
            "error_rate",
            "anomaly_score",
            "z_score_p95",
            "kmeans_anomaly",
            "zscore_anomaly",
            "is_actual_fault",
            "fault_type",
            "last_ingest_time"
        )
    )

    print("\nAperçu Gold Anomalies :")
    anomalies_out.show(15, truncate=False)

    if anomalies_out.limit(1).count() > 0:
        write_gold_hudi(
            df=anomalies_out,
            table_name="gold_anomalies",
            record_key="anomaly_id",
            precombine_field="last_ingest_time",
            partition_field="event_date",
            path="s3a://gold/anomalies/"
        )

    print("ANOMALY DETECTION & EVALUATION COMPLETED SUCCESSFULLY.")
    spark.stop()


if __name__ == "__main__":
    main()
