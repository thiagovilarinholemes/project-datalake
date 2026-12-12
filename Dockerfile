
FROM python:3.11-slim-bookworm

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    ca-certificates \
    curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

ENV PYSPARK_PYTHON=python
ENV PYSPARK_DRIVER_PYTHON=python

WORKDIR /app

# Instalar as dependências
RUN pip install --no-cache-dir pyspark==3.5.6 \
    pandas \
    pyarrow \
    sqlalchemy \
    pymysql \
    python-dotenv \
    google-cloud-bigquery \
    google-auth

RUN pip install --upgrade pip

# Instalar driver JDBC MySQL
# RUN mkdir -p /opt/jars && \
#     curl -fL \
#     https://repo.maven.apache.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar \
#     -o /opt/jars/mysql-connector-j-8.4.0.jar

CMD ["python", "--version"]
