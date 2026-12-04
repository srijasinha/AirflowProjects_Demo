FROM apache/airflow:3.3.1-python3.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

RUN pip install --no-cache-dir setuptools wheel

RUN pip install --no-cache-dir --no-build-isolation "pyspark==3.5.6"



FROM apache/airflow:3.3.1

USER airflow

RUN python -m pip install --no-cache-dir openpyxl
