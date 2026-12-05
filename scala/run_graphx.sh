#!/usr/bin/env bash
# Lance le calcul GraphX (Scala) dans le conteneur jupyter, sur le cluster Spark standalone.
# A lancer depuis la racine du projet, dans Git Bash : bash scala/run_graphx.sh
export MSYS_NO_PATHCONV=1
docker cp scala/graphx_fastfood.scala jupyter:/home/jovyan/graphx_fastfood.scala
docker exec jupyter spark-shell \
  --master spark://spark-master:7077 \
  --total-executor-cores 2 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.sql.shuffle.partitions=8 \
  -i /home/jovyan/graphx_fastfood.scala
