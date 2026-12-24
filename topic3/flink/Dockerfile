FROM flink:1.19.2-scala_2.12-java11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
# Version tương thích với Flink 1.19; đặt vào lib trên cả JM, TM, SQL client.
RUN curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar -o /opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar
