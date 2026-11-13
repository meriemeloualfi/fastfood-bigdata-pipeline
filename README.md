# FastFood.ma : Pipeline temps réel Spark + Kafka

Projet Écosystème Big Data 2, EMSI 5IADATA1, 2026-2027

**Réalisé par :** EL OUALFI Meriem & BOUTARFA Wafae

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

| Service | Adresse |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Jupyter (token : `bigdata`) | http://localhost:8888 |
| MinIO Console (`minioadmin` / `minioadmin`) | http://localhost:9001 |
| Kafka (bootstrap server, pas une page web) | `localhost:9092` depuis Windows, `kafka:9092` depuis les conteneurs |

## Avancement
- [x] Partie 1 : Cluster
- [x] Partie 2 : RDD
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

## Partie 2 : Traitement batch avec SparkCore (RDD)

**Ce qui a été fait :**
1. Génération des données avec `producer.py` : `python producer.py --mode restaurants` (200 restaurants, `data/restaurants.json`) puis `python producer.py --mode file --n 50000` (149 479 événements, `data/orders_history.jsonl`, avec environ 5 % de retards et 2 % de doublons).
2. Upload de `orders_history.jsonl` (35,2 Mo) dans MinIO : `lake/bronze/history/`.
3. Notebook `notebooks/partie2_rdd.ipynb` : SparkSession avec accès S3A à MinIO, puis chargement en RDD (`sc.textFile`) et parsing (`json.loads`).
4. `filter` pour garder les commandes `DELIVERED`.
5. Chiffre d'affaires par ville : `map` + `reduceByKey`.
6. Panier moyen par ville en un seul passage : `reduceByKey` sur `(somme, nombre)`.
7. Top 5 des restaurants par commandes livrées : `reduceByKey` + `takeOrdered`.
8. Lineage avec `toDebugString()` et analyse du DAG dans Spark UI.

**Résultats :**

| Ville | CA (MAD) | Panier moyen (MAD) |
|---|---|---|
| Casablanca | 3 105 631,59 | 165,03 |
| Rabat | 2 012 397,80 | 164,67 |
| Marrakech | 1 647 900,32 | 165,10 |
| Tanger | 1 061 276,77 | 165,51 |

Top 5 restaurants (commandes livrées) : R-089 (280), R-090 (269), R-011 (269), R-109 (268), R-012 (265).

Temps d'exécution RDD (référence pour la Partie 3) : CA 1,23 s, panier moyen 0,62 s, top 5 0,67 s.

**Analyse :**
- **Transformations (lazy)** : `map`, `filter`, `reduceByKey`, `mapValues`. **Actions** : `count`, `collect`, `takeOrdered`, `first`.
- **DAG : 2 stages**, séparés par le shuffle provoqué par `reduceByKey`. Seuls 432 B sont échangés entre les stages, grâce à la combinaison locale (map-side combine) avant le shuffle.
- **Lineage** : `HadoopRDD` (textFile) → `MapPartitionsRDD` → `PairwiseRDD` (reduceByKey) → `ShuffledRDD` → `PythonRDD`. Il permet la tolérance aux pannes : une partition perdue est recalculée à partir de la source en rejouant les transformations.
- Les doublons (2 %) ne sont pas encore supprimés : ils le seront en Partie 5 avec `dropDuplicates`.

**Preuves** (dossier `screenshots/`) :
- `05_minio_bronze_history.png` : fichier dans `lake/bronze/history/`
- `05b_rdd_chargement.png` : chargement du RDD (149 479 événements)
- `06_rdd_resultats.png` : CA, panier moyen, top 5 et lineage
- `07_spark_ui_jobs.png` : jobs terminés dans Spark UI
- `08_dag_rdd.png` : DAG du calcul du CA (2 stages)

**Notes techniques :**
- Accès à MinIO depuis Spark : `hadoop-aws:3.3.4` et `aws-java-sdk-bundle:1.12.262` (téléchargés au premier lancement), `fs.s3a.endpoint = http://minio:9000`, `path.style.access = true`.
- `restaurants.json` est au format JSON Lines (un objet par ligne), lu directement par `spark.read.json`.
- `orders_history.jsonl` n'est pas versionné dans Git (voir `.gitignore`) : le régénérer avec `producer.py`.