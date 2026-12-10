FROM python:3.11-slim-bookworm AS producer
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install --no-cache-dir "requests>=2.32,<3" "python-dotenv>=1,<2" \
    "kafka-python>=2.2,<3" "jsonschema[format]>=4.23,<5"
COPY kafka_ingestion kafka_ingestion
COPY simulator simulator
COPY contracts contracts

FROM python:3.11-slim-bookworm AS spark
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_SUBMIT_ARGS="--driver-memory 1g --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=8 pyspark-shell"
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir "pyspark==3.5.9" "jsonschema[format]>=4.23,<5" "psycopg2-binary>=2.9,<3"
RUN set -eu; spark_jars=$(python -c 'from pathlib import Path; import pyspark; print(Path(pyspark.__file__).parent / "jars")'); \
    for artifact in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.9/spark-sql-kafka-0-10_2.12-3.5.9.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.9/spark-token-provider-kafka-0-10_2.12-3.5.9.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hudi/hudi-spark3.5-bundle_2.12/1.1.1/hudi-spark3.5-bundle_2.12-1.1.1.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; \
    do curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/$artifact" \
       -o "$spark_jars/${artifact##*/}"; done
COPY contracts contracts
COPY spark spark
COPY grafana/refresh_serving.py grafana/init_db.sql grafana/
COPY ml/common.py ml/common.py
COPY deploy/vps/refresh.sh /app/refresh.sh
# The serving refresh imports ml.common, which loads PySpark MLlib.
RUN pip install --no-cache-dir "numpy>=1.26,<2"
