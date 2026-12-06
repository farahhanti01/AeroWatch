FROM apache/spark:3.5.3-python3 AS spark
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY --from=spark /opt/spark /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

USER airflow
RUN python -m pip install --no-cache-dir --target /home/airflow/spark-python \
    numpy==1.24.4 \
    great-expectations==1.1.0 \
    mlflow-skinny==2.17.2 \
    "pyOpenSSL>=26.3,<27"