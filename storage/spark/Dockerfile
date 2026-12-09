FROM local-pyspark:3.5.1
USER root
# Include all dependencies: S3A, Hudi and Kafka
COPY jars/*.jar /opt/spark/jars/
WORKDIR /opt/spark/work-dir
CMD ["bash"]
