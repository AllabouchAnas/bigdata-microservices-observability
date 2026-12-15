import argparse
import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from spark_utils import get_spark_session


GOLD_TABLES = {
    "gold_latency_sla": "s3a://gold/latency_sla/",
    "gold_sla_daily": "s3a://gold/sla_daily/",
    "gold_trace_summaries": "s3a://gold/trace_summaries/",
    "gold_service_dependencies": "s3a://gold/service_dependencies/",
    "gold_anomalies": "s3a://gold/anomalies/"
}
REQUIRED_TABLES = {
    "gold_latency_sla",
    "gold_sla_daily",
    "gold_trace_summaries",
    "gold_service_dependencies",
}


def parse_args():
    parser = argparse.ArgumentParser(description="Export Gold Hudi tables to PostgreSQL for Grafana")
    parser.add_argument("--pg-url", type=str, default=os.environ.get("POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/observability"))
    parser.add_argument("--pg-user", type=str, default=os.environ.get("POSTGRES_USER", "obs_user"))
    parser.add_argument("--pg-password", type=str, default=os.environ.get("POSTGRES_PASSWORD", "obs_pass"))
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session("GoldToPostgresExport")

    jdbc_props = {
        "user": args.pg_user,
        "password": args.pg_password,
        "driver": "org.postgresql.Driver"
    }

    failures = []
    for pg_table, s3_path in GOLD_TABLES.items():
        try:
            df = spark.read.format("hudi").load(s3_path)
            # Supprimer les colonnes techniques Hudi avant export SQL
            business_cols = [c for c in df.columns if not c.startswith("_hoodie_")]
            clean_df = df.select(*business_cols)

            print(f"Export de {pg_table} ({clean_df.count()} lignes) vers PostgreSQL...")
            if clean_df.limit(1).count() == 0 and pg_table in REQUIRED_TABLES:
                raise RuntimeError(f"Required Gold table {pg_table} is empty")
            if clean_df.limit(1).count() == 0:
                print(f"[INFO] Optional Gold table {pg_table} is empty; keeping its existing PostgreSQL table.")
                continue
            (
                clean_df.write
                .jdbc(url=args.pg_url, table=pg_table, mode="overwrite", properties=jdbc_props)
            )
        except Exception as exc:
            message = f"Could not export {pg_table} ({s3_path}): {exc}"
            if pg_table in REQUIRED_TABLES:
                failures.append(message)
                print(f"[ERROR] {message}")
            else:
                print(f"[WARN] {message}")

    spark.stop()
    if failures:
        raise RuntimeError("Gold PostgreSQL export failed: " + "; ".join(failures))
    print("GOLD TO POSTGRES EXPORT FINISHED.")


if __name__ == "__main__":
    main()
