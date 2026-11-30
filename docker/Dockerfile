# Imagem única do cluster (Parte 2): todos os nós usam a mesma imagem, o que garante
# o mesmo Java, o mesmo Hadoop e o mesmo Python no driver e nos executores do YARN.
#
#   Hadoop 3.4.2 (HDFS + YARN)  copiado da imagem oficial apache/hadoop
#   Java 11 (Eclipse Temurin)   suportado pelo Hadoop 3.4 e pelo Spark 3.5
#   Python 3.11 + PySpark 3.5.9 (Spark 3.5.9 com cliente Hadoop 3.3.4, compatível com o HDFS 3.4)

FROM apache/hadoop:3.4.2 AS hadoop
USER root
# Remove documentação e as bibliotecas de nuvem (AWS/Azure), que não são usadas: imagem menor
RUN rm -rf /opt/hadoop/share/doc /opt/hadoop/share/hadoop/tools/lib/*

FROM eclipse-temurin:11-jre-jammy AS java

FROM python:3.11-slim-bookworm

ENV JAVA_HOME=/opt/java/openjdk \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_HDFS_HOME=/opt/hadoop \
    HADOOP_YARN_HOME=/opt/hadoop \
    HADOOP_COMMON_HOME=/opt/hadoop \
    ARROW_LIBHDFS_DIR=/opt/hadoop/lib/native \
    LD_LIBRARY_PATH=/opt/hadoop/lib/native \
    USER=root \
    TZ=America/Sao_Paulo \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/projeto

COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=hadoop /opt/hadoop /opt/hadoop

RUN apt-get update \
 && apt-get install -y --no-install-recommends procps curl tini netcat-openbsd \
 && rm -rf /var/lib/apt/lists/*

COPY requirements-cluster.txt /tmp/requirements-cluster.txt
RUN pip install --no-cache-dir -r /tmp/requirements-cluster.txt

# SPARK_HOME aponta para o PySpark instalado pelo pip (ele traz a distribuição completa do Spark)
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PYSPARK_PYTHON=/usr/local/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3
ENV PATH=/opt/java/openjdk/bin:/opt/hadoop/bin:/opt/hadoop/sbin:${SPARK_HOME}/bin:${PATH}

COPY hadoop/ /opt/hadoop/etc/hadoop/
COPY spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && sed -i 's/\r$//' /entrypoint.sh \
 && mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/yarn/local /hadoop/yarn/logs /projeto

WORKDIR /projeto
ENTRYPOINT ["/usr/bin/tini", "--", "/entrypoint.sh"]
