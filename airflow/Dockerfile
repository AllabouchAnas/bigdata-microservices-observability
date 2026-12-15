FROM apache/airflow:2.10.5-python3.11
USER airflow
COPY --chown=airflow:root airflow/entrypoint.sh /opt/airflow/entrypoint.sh
RUN pip install --no-cache-dir \
    "apache-airflow-providers-docker==3.13.0" \
    "boto3==1.35.90" \
    "confluent-kafka==2.6.1" \
    "psycopg2-binary==2.9.10" \
    "requests==2.32.3"
