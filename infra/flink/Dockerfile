FROM flink:1.20.3-scala_2.12-java17
USER root
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/flink-sql-connector-kafka.jar
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka.jar && mkdir -p /checkpoints && chown -R flink:flink /checkpoints
USER flink
