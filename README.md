# FastFood.ma : Pipeline temps réel Spark + Kafka

Projet Écosystème Big Data 2, EMSI 5IADATA1, 2026-2027

**Auteur :** EL OUALFI Meriem

## Stack
- Apache Spark 3.5.3 (1 Master + 2 Workers, mode standalone)
- Apache Kafka 3.7.0 (KRaft)
- MinIO (S3) : couches Bronze / Silver / Gold
- Delta Lake, GraphFrames, GraphX
- Docker Compose, Jupyter PySpark

## Lancement
```bash
docker compose up -d
```

| Service | URL |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Jupyter (token : `bigdata`) | http://localhost:8888 |
| MinIO Console (`minioadmin` / `minioadmin`) | http://localhost:9001 |
| Kafka | localhost:9092 |

## Avancement
- [x] Partie 1 : Cluster
- [ ] Partie 2 : RDD
- [ ] Partie 3 : DataFrames
- [ ] Partie 4 : Structured Streaming
- [ ] Partie 5 : Pipeline production
- [ ] Partie 6 : GraphX / GraphFrames

## Partie 1 : Mise en place du cluster

**Ce qui a été fait :**
1. Écriture du `docker-compose.yml` : Kafka (KRaft), MinIO, Spark Master, 2 Spark Workers (2 cœurs et 2 Go chacun), Jupyter PySpark.
2. Création du bucket `lake` dans MinIO.
3. Création du topic Kafka `orders` avec 3 partitions.
4. Connexion d'une SparkSession au Master (`spark://spark-master:7077`) depuis Jupyter : version 3.5.3, `defaultParallelism = 4`.

**Preuves** (dossier `screenshots/`) :
- `01_spark_master_2workers.png` : Spark Master UI avec 2 Workers `ALIVE`
- `02_minio_bucket_lake.png` : bucket `lake` dans MinIO
- `03_kafka_topic.png` : topic `orders` avec 3 partitions
- `04_sparksession.png` : SparkSession connectée au cluster

**Notes techniques :**
- Image MinIO : `cgr.dev/chainguard/minio`, car l'image officielle `minio/minio` n'est plus disponible sur Docker Hub.
- Spark et Jupyter utilisent la même image (`quay.io/jupyter/pyspark-notebook:spark-3.5.3`) pour garantir les mêmes versions de Spark et de Python.
- Les Workers utilisent `--work-dir /tmp/spark-work`, car l'utilisateur `jovyan` ne peut pas écrire dans `/usr/local/spark`.
- Sous Git Bash (Windows), préfixer les `docker exec` par `MSYS_NO_PATHCONV=1`.