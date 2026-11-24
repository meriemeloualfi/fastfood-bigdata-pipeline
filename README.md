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
- [x] Partie 3 : DataFrames
- [x] Partie 4 : Structured Streaming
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
- Les doublons (2 %) ne sont pas traités en Partie 2 : ils sont supprimés dans la couche Silver (Partie 3), puis en streaming avec `dropDuplicates` et watermark (Partie 5).

**Preuves** (dossier `screenshots/`) :
- `05_minio_bronze_history.png` : fichier dans `lake/bronze/history/`
- `06_rdd_chargement.png` : chargement du RDD (149 479 événements)
- `06_rdd_resultats.png` : CA, panier moyen, top 5 et lineage
- `07_spark_ui_jobs.png` : jobs terminés dans Spark UI
- `08_dag_rdd.png` : DAG du calcul du CA (2 stages)

**Notes techniques :**
- Accès à MinIO depuis Spark : `hadoop-aws:3.3.4` et `aws-java-sdk-bundle:1.12.262` (téléchargés au premier lancement), `fs.s3a.endpoint = http://minio:9000`, `path.style.access = true`.
- `restaurants.json` est au format JSON Lines (un objet par ligne), lu directement par `spark.read.json`.
- `orders_history.jsonl` n'est pas versionné dans Git (voir `.gitignore`) : le régénérer avec `producer.py`.

## Partie 3 : Spark SQL et DataFrames

**Ce qui a été fait** (notebook `notebooks/partie3_dataframes.ipynb`) :
1. Lecture de `orders_history.jsonl` (depuis MinIO) et de `restaurants.json` avec un **schéma explicite** (`StructType`), sans inférence : 149 479 commandes et 200 restaurants.
2. CA par ville en **API DataFrame** puis en **SQL** (`createOrReplaceTempView` + `spark.sql`) : résultats identiques à ceux des RDD.
3. **Jointure** commandes et restaurants, CA par catégorie et par ville.
4. **UDF** `distance_band` (court < 2 km, moyen 2 à 5 km, long > 5 km) comparée à la version native `when/otherwise`.
5. Écriture de la couche **Silver** en **Parquet partitionné par `city`** : `lake/silver/orders_history/`. Nettoyage appliqué : suppression des lignes sans champ clé, `dropDuplicates(["order_id", "status"])`, ajout de `category` et de `distance_band`.
6. `explain(True)` sur la jointure et lecture du DAG dans Spark UI.

**Temps mesurés :**

| Mesure | Temps |
|---|---|
| RDD, CA par ville (Partie 2) | 1,23 s |
| DataFrame, CA par ville (1ʳᵉ exécution) | 2,50 s |
| SQL, CA par ville | 1,20 s |
| Jointure + CA par catégorie | 1,83 s |
| UDF Python, passe 1 / passe 2 | 2,06 s / 0,84 s |
| `when/otherwise`, passe 1 / passe 2 | 0,70 s / 0,71 s |

La 1ʳᵉ exécution du DataFrame inclut le démarrage des Executors et la compilation par Catalyst, ce qui explique l'écart avec les RDD. Les mesures comparables sont celles de la 2ᵉ passe.

**Analyse :**
- **UDF contre natif** : l'UDF Python sérialise chaque ligne entre la JVM et un processus Python et reste opaque pour Catalyst. `when/otherwise` s'exécute dans la JVM, est optimisé par Catalyst et compilé par Tungsten (3 fois plus rapide à la 1ʳᵉ passe). L'écart de la 2ᵉ passe est faible sur 150 000 lignes, mais il grandit avec le volume.
- **Plan de la jointure (`explain(True)`)** :
  - *Plan logique* : `Aggregate` ← `Filter(status = DELIVERED)` ← `Join LeftOuter` ← 2 lectures JSON.
  - *Plan optimisé (Catalyst)* : le filtre est descendu avant la jointure (predicate pushdown) et seules les colonnes utiles sont conservées (column pruning).
  - *Plan physique* : `BroadcastHashJoin` (le référentiel de 200 lignes est diffusé à tous les Executors, la grosse table n'est pas redistribuée), puis `HashAggregate` partiel, `Exchange hashpartitioning(city, category)` et `HashAggregate` final.
- **RDD, DataFrame, Dataset** :
  - *RDD* : API bas niveau, pas de schéma, pas d'optimiseur, lambdas Python opaques.
  - *DataFrame* : données structurées avec schéma, optimisées par Catalyst (plans) et Tungsten (mémoire et génération de code).
  - *Dataset* : DataFrame typé à la compilation, disponible uniquement en Scala et Java (donc pas en PySpark).
- Le DAG de la capture 14 montre un stage grisé (*skipped*) : Spark a réutilisé les fichiers de shuffle d'un job précédent de la même requête.

**Preuves** (dossier `screenshots/`) :
- `09_df_schema_chargement.png` : schéma explicite et chargement
- `10_df_ca_ville.png` : CA par ville en DataFrame
- `11_df_sql_ca.png` : CA par ville en SQL
- `11b_df_jointure_categorie.png` : jointure, CA par catégorie et par ville
- `12_df_udf_vs_native.png` : UDF contre `when/otherwise`
- `13_explain_true.png` : `explain(True)` (BroadcastHashJoin)
- `14_spark_ui_dag_df.png` : DAG et stages dans Spark UI
- `15_minio_silver_parquet.png` : Parquet partitionné par `city` dans `lake/silver/orders_history/`
- `16_mc_ls_bronze_silver.png` : `mc ls --recursive local/lake/` (couches Bronze et Silver)

## Partie 4 : Structured Streaming depuis Kafka

**Ce qui a été fait** (notebook `notebooks/partie4_streaming.ipynb`) :
1. Lancement du producteur en mode Kafka : `python producer.py --mode kafka --rate 20` (puis `--rate 10` pour obtenir des sorties console lisibles lors des captures).
2. Lecture du topic `orders` avec `spark.readStream.format("kafka")` (`startingOffsets = latest`).
3. Conversion de la colonne `value` en colonnes typées avec `from_json` et le schéma explicite de la Partie 3.
4. Flux brut affiché dans un **sink console** en `outputMode("append")`.
5. Écriture en parallèle du flux brut (JSON) dans `lake/bronze/orders_raw/`, avec un **checkpoint dédié**.
6. Comptage des commandes **par ville et par statut** en console, en `outputMode("complete")` (trigger de 10 secondes).
7. Ajout d'un **watermark de 10 minutes** sur `event_time` avec une agrégation par fenêtre de 10 minutes et par ville (`outputMode("update")`).

**Résultats :**
- **Comptage par ville et statut** : chaque micro-batch affiche les 16 lignes (4 villes × 4 statuts). Les compteurs ne font que croître d'un batch à l'autre, par exemple Casablanca `CREATED` passe de 303 (Batch 17) à 321 (Batch 18).
- **Watermark** (`lastProgress` de la requête) :

| Moment | max `event_time` vu | Watermark | Lignes ignorées |
|---|---|---|---|
| Premier relevé | 13:38:30 | 13:28:19 | 0 |
| Second relevé | 13:41:29 | 13:31:19 | **2** |

Le watermark vaut environ `max(event_time) − 10 min`. Il passe de 13:28:19 à 13:31:19, dépasse alors la fin de la fenêtre 13:20-13:30, et les événements en retard de cette fenêtre sont rejetés : 2 lignes sont comptées dans `numRowsDroppedByWatermark`.

**Exemples d'événements en retard** (tirés des logs, `foreachBatch` affichant les événements dont `event_time` est inférieur à `max − 10 min`) :

| order_id | Ville | event_time | max event_time | Seuil (max − 10 min) | Retard |
|---|---|---|---|---|---|
| ORD-0001840 | Rabat | 13:29:27 | 13:44:19 | 13:34:19 | environ 15 min |
| ORD-0004393 | Marrakech | 13:32:22 | 13:44:19 | 13:34:19 | environ 12 min |
| ORD-0004129 | Marrakech | 13:34:04 | 13:44:29 | 13:34:29 | environ 10 min 25 s |

**Analyse :**
- **Modèle source → transformation → sink (table infinie)** : le flux Kafka est vu comme une table à laquelle on ajoute continuellement des lignes. Spark exécute la requête de façon incrémentale sur les nouvelles lignes de chaque micro-batch et envoie le résultat au sink.
- **Micro-batch et traitement continu** : avec `trigger(processingTime="10 seconds")`, Spark traite des petits lots (latence de l'ordre de la seconde, garantie exactly-once, toutes les opérations disponibles). Avec `trigger(continuous="1 second")`, chaque ligne est traitée dès son arrivée (latence d'environ 1 ms), mais avec une garantie at-least-once et un nombre limité d'opérations (pas d'agrégation). Nous avons utilisé le micro-batch.
- **Modes de sortie** :
  - `append` : seules les nouvelles lignes finales sont émises (flux brut, Bronze).
  - `update` : seules les lignes modifiées depuis le dernier batch sont émises (agrégation avec watermark).
  - `complete` : toute la table de résultats est réécrite à chaque batch (comptage par ville et statut).
- **Événement arrivant avec 15 minutes de retard** : le watermark vaut `max(event_time) − 10 min`. Un événement n'est ignoré que si sa fenêtre est déjà fermée, c'est-à-dire si la fin de la fenêtre est inférieure ou égale au watermark. `ORD-0001840` (Rabat, 13:29:27) appartient à la fenêtre 13:20-13:30, fermée dès que le watermark dépasse 13:30 : l'événement est donc ignoré par l'agrégation. Tant que le watermark est resté à 13:28:19, cette fenêtre était encore ouverte et acceptait des événements en retard (petits compteurs visibles dans la capture 20b).
- Le watermark d'un batch est calculé à partir du maximum du batch précédent, d'où un écart de quelques secondes avec `max − 10 min`.

**Preuves** (dossier `screenshots/`) :
- `17_streaming_console.png` : sink console avec plusieurs micro-batches successifs
- `18_minio_bronze_orders_raw.png` : fichiers JSON dans `lake/bronze/orders_raw/`
- `19_streaming_counts_complete.png` : comptage par ville et statut (`complete`), Batch 17 puis Batch 18
- `20_streaming_watermark.png` : watermark, max `event_time` et lignes ignorées
- `20b_streaming_watermark_update.png` : fenêtres mises à jour en mode `update`
- `21_streaming_evenement_retard.png` : événements en retard (plus de 10 min)

**Notes techniques :**
- Package Kafka : `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`, téléchargé au premier lancement avec `hadoop-aws` et `aws-java-sdk-bundle`.
- Chaque requête de streaming doit avoir un `queryName` unique : relancer une cellule sans avoir arrêté la précédente provoque une `IllegalArgumentException`. Arrêt de toutes les requêtes : `for q in spark.streams.active: q.stop()`.
- Les `WARN TaskKilled ... Stage cancelled` apparaissent à l'arrêt d'une requête et sont normaux. Le `WARN` sur le checkpoint temporaire concerne les requêtes console, qui n'ont pas de checkpoint défini.
- Le producteur tourne dans le conteneur Jupyter : `docker exec -d jupyter bash -c "cd /home/jovyan && python producer.py --mode kafka --rate 10 > /tmp/producer.log 2>&1"` (arrêt : `docker exec jupyter pkill -f producer.py`).
- Pour afficher un seul micro-batch dans le terminal : `docker logs --since 12s jupyter`.
