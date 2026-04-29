FROM python:3.12-slim AS base
WORKDIR /opt/finvault
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


FROM apache/spark:3.5.1 AS spark-service
USER root
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /opt/spark/jars/

COPY --from=base /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
USER spark


FROM apache/airflow:2.9.0 AS airflow-service
USER root
RUN apt-get update && apt-get install -y openjdk-17-jre-headless && \
    apt-get clean
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
COPY --from=base /usr/local/lib/python3.12/site-packages /home/airflow/.local/lib/python3.12/site-packages
USER airflow