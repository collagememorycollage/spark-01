FROM quay.io/jupyter/scipy-notebook:latest

USER root

# Установка Java (необходима для Spark)
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Установка PySpark и библиотек
RUN pip install --no-cache-dir pyspark matplotlib seaborn

USER jovyan
WORKDIR /home/jovyan/work

