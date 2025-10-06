FROM astrocrpublic.azurecr.io/runtime:3.1-1

USER root

# Instala Java 17 (headless, suficiente para PySpark) e dependências
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk-headless wget curl ca-certificates && \
    apt-get clean

# Define JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH
RUN useradd -ms /bin/bash airflow
USER airflow

# Instala providers do Airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-google \
    apache-airflow-providers-slack \
    apache-airflow-providers-postgres
