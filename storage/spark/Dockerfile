FROM curlimages/curl:8.12.1 AS dependencies
WORKDIR /jars
RUN set -eux; \
    curl -fL -o hudi-spark3.5-bundle_2.12-0.15.0.jar https://repo.maven.apache.org/maven2/org/apache/hudi/hudi-spark3.5-bundle_2.12/0.15.0/hudi-spark3.5-bundle_2.12-0.15.0.jar; \
    curl -fL -o hadoop-aws-3.3.4.jar https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar; \
    curl -fL -o aws-java-sdk-bundle-1.12.262.jar https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; \
    curl -fL -o spark-sql-kafka-0-10_2.12-3.5.1.jar https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar; \
    curl -fL -o spark-token-provider-kafka-0-10_2.12-3.5.1.jar https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar; \
    curl -fL -o kafka-clients-3.4.1.jar https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar; \
    curl -fL -o commons-pool2-2.11.1.jar https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    curl -fL -o postgresql-42.7.3.jar https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

FROM apache/spark:3.5.1-python3
USER root
COPY --from=dependencies /jars/ /opt/spark/jars/
COPY --chown=spark:spark analytics/ /opt/spark/work-dir/analytics/
COPY --chown=spark:spark storage/ /opt/spark/work-dir/storage/
COPY --chown=spark:spark ops/ /opt/spark/work-dir/ops/
WORKDIR /opt/spark/work-dir
USER root
RUN pip install --no-cache-dir numpy
USER spark
CMD ["/bin/bash"]
