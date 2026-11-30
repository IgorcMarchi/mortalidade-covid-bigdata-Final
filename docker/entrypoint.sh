#!/usr/bin/env bash
# Papel de cada contêiner do cluster: namenode | resourcemanager | worker | historyserver | jupyter
set -euo pipefail

esperar_hdfs() {
  until hdfs dfsadmin -safemode get >/dev/null 2>&1; do
    echo "aguardando o NameNode..."; sleep 3
  done
  hdfs dfsadmin -safemode wait
}

papel="${1:-}"
case "$papel" in
  namenode)
    if [ ! -d /hadoop/dfs/name/current ]; then
      hdfs namenode -format -nonInteractive -clusterId mortalidade-covid
    fi
    exec hdfs namenode
    ;;

  resourcemanager)
    exec yarn resourcemanager
    ;;

  worker)
    # Cada worker roda um DataNode (armazenamento) e um NodeManager (processamento),
    # como num cluster real em que os dados ficam perto da computação.
    hdfs datanode &
    yarn nodemanager &
    wait -n
    exit $?
    ;;

  historyserver)
    esperar_hdfs
    hdfs dfs -mkdir -p /spark-logs
    exec spark-class org.apache.spark.deploy.history.HistoryServer
    ;;

  jupyter)
    esperar_hdfs
    hdfs dfs -mkdir -p /datalake/bronze /datalake/silver /datalake/gold /spark-logs /spark-jars /yarn-logs /user/root
    if [ "$(hdfs dfs -ls /spark-jars | grep -c '\.jar$' || true)" -lt 10 ]; then
      echo "publicando os jars do Spark em hdfs:///spark-jars ..."
      hdfs dfs -put -f "${SPARK_HOME}"/jars/*.jar /spark-jars/
    fi
    exec jupyter lab --ip=0.0.0.0 --port=8888 --allow-root --no-browser \
      --IdentityProvider.token='' --ServerApp.password='' --ServerApp.root_dir=/projeto
    ;;

  *)
    exec "$@"
    ;;
esac
