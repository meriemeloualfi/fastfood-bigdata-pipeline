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
- [x] Partie 5 : Pipeline production
- [x] Partie 6 : GraphX / GraphFrames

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

## Partie 5 : Pipeline de production Spark–Kafka

**Ce qui a été fait** (notebook `notebooks/partie5_pipeline.ipynb`) :
1. **Nettoyage et dédoublonnage** : watermark de 10 minutes sur `event_time` et `dropDuplicatesWithinWatermark(["order_id", "status"])` (variante de `dropDuplicates` disponible depuis Spark 3.5, qui purge l'état après le watermark).
2. **Enrichissement** : jointure stream-static avec le référentiel `restaurants.json` (`broadcast`, ajout de `category`), colonne `distance_band` (court < 2 km, moyen 2 à 5 km, long > 5 km) et colonne `date`.
3. **Sink Silver** : Parquet partitionné par `city` et `date` dans `lake/silver/orders_clean/`, trigger de 60 secondes, checkpoint dédié.
4. **Fenêtrage** par ville :
   - fenêtre **tumbling** de 10 minutes : nombre de commandes (`CREATED`) et chiffre d'affaires (`DELIVERED`) ;
   - fenêtre **sliding** de 10 minutes glissant toutes les 5 minutes : taux d'annulation (`CANCELLED` / `CREATED`) ;
   - fenêtre **session** (`session_window`, inactivité de 5 minutes) par `courier_id` : durée de la session de travail d'un livreur.
5. **Sink Gold** : KPI de la fenêtre tumbling en **Delta Lake** dans `lake/gold/kpi_city_10min/`, relus en batch, puis `DESCRIBE HISTORY`.
6. **Offsets et consumer groups** : arrêt de Silver, le producteur continue d'émettre, redémarrage avec le même checkpoint, comptage avant et après, comparaison avec `kafka-consumer-groups.sh --describe`.
7. **Bronze** régénéré pour la capture finale (`lake/bronze/orders_raw/`, même code qu'en Partie 4).

**Résultats :**

*Fenêtre glissante (taux d'annulation)*, extrait : fenêtre 16:55 à 17:05, Casablanca 2 annulées pour 14 créées (0,143), Tanger 1 pour 7 (0,143), Rabat 0 pour 11. Une commande appartient à **deux fenêtres** qui se chevauchent. Le taux vaut `NULL` quand aucune commande n'est créée dans la fenêtre (division par 0).

*Fenêtre session*, extrait : le livreur `L-CAS-03` a une session de 16:55:38 à 17:08:18 (12,7 min, 8 événements). Beaucoup de livreurs affichent 6,0 min : la session ne se ferme qu'après 5 minutes d'inactivité, donc `fin_session` inclut ce silence et la durée de travail réelle vaut environ `durée − 5 min`.

*Reprise sur offsets (Silver)* :

| Mesure | Avant l'arrêt | Après la reprise |
|---|---|---|
| Lignes dans Silver | 9 365 | **17 866** (+8 501) |
| Doublons | 0 | **0** |
| Dernier batch du checkpoint | 32 | **40** |
| Offsets Kafka (partitions 0, 1, 2) | 38 719, 38 654, 39 867 | **41 700, 41 754, 43 081** |

Les offsets ont avancé sans retour à zéro : Spark a repris exactement où il s'était arrêté, sans perte (le nombre de lignes augmente) ni doublon. Environ 9 300 messages ont été lus pour 8 501 lignes ajoutées : l'écart vient du dédoublonnage (2 % de doublons émis par le producteur) et des événements écartés par le watermark.

*Consumer group Kafka* (`demo-group`, consommateur de démonstration qui a lu 50 messages) :

| Partition | CURRENT-OFFSET | LOG-END-OFFSET | LAG |
|---|---|---|---|
| 0 | 50 | 42 007 | 41 957 |
| 1 | 0 | 42 026 | 42 026 |
| 2 | 0 | 43 411 | 43 411 |

*Table Delta Gold* : 40 lignes au moment de la capture, une par fenêtre de 10 minutes et par ville (`window_start`, `window_end`, `city`, `nb_commandes`, `ca_mad`). La première fenêtre (16:20 à 16:30) est incomplète, car le pipeline a démarré vers 16:36. `DESCRIBE HISTORY` montre une version `STREAMING UPDATE` par micro-batch.

**Analyse :**
- **Exactly-once**, grâce à trois éléments combinés :
  1. *Source rejouable* : Kafka conserve les messages et chaque message a un offset, Spark peut relire exactement la même plage.
  2. *Checkpoint* : avant chaque micro-batch, Spark écrit la plage d'offsets dans `checkpoints/.../offsets` et la fin du batch dans `commits`. Après un arrêt, il reprend au dernier batch non validé.
  3. *Sink idempotent ou transactionnel* : le sink Parquet utilise le journal `_spark_metadata` et Delta Lake le journal transactionnel `_delta_log`. Un batch rejoué n'est pas compté deux fois.
- **Pourquoi le sink console ne l'offre pas** : il n'écrit rien de durable, ne mémorise pas les batchs validés, et un batch rejoué serait simplement affiché une seconde fois.
- **Doublons et rejeux sont deux problèmes distincts** : `dropDuplicates` supprime les doublons applicatifs (2 % du producteur), alors que l'exactly-once évite de compter deux fois un batch rejoué.
- **Offsets Spark contre consumer group Kafka** : Spark ne valide pas ses offsets dans Kafka, il les garde dans son checkpoint, qui est la source de vérité pour la reprise. Le groupe `demo-group` est un consommateur classique : Kafka enregistre sa position (`CURRENT-OFFSET`) et le retard (`LAG`).
- **Historique Delta** : le saut entre la version 53 (17:30) et la version 54 (22:11) correspond à la coupure de Docker. Gold a repris au bon endroit, et les versions 55 et 56 ont écrit les fenêtres arrivées à échéance après la reprise (4 et 16 lignes).
- **Remarque sur la reprise** : l'arrêt de Silver a duré plusieurs heures (coupure de Docker après un disque plein) au lieu des 2 minutes prévues. Le principe est le même et la preuve reste valable. Après le redémarrage, le producteur repart de `ORD-0000001` : le comptage « après » utilise donc la clé `(order_id, status, event_time)` pour distinguer un vrai doublon de rejeu de deux commandes différentes portant le même identifiant.

**Preuves** (dossier `screenshots/`) :
- `22_silver_orders_clean_minio.png` : Parquet partitionné par `city` et `date` dans `lake/silver/orders_clean/`
- `23_sliding_window.png` : fenêtre glissante, taux d'annulation par ville
- `24_session_window.png` : sessions des livreurs
- `25a_comptage_avant.png` et `25_checkpoint_offsets_avant.png` : comptage et offsets du checkpoint avant l'arrêt
- `26_comptage_apres.png` et `26_checkpoint_offsets_apres.png` : comptage et offsets après la reprise
- `27_consumer_groups.png` : `kafka-consumer-groups.sh --describe`
- `28_gold_delta.png` : table Delta Gold relue en batch
- `29_describe_history.png` : `DESCRIBE HISTORY` sur la table Gold
- `30_mc_ls_trois_couches.png` : couches Bronze, Silver et Gold dans MinIO

**Notes techniques :**
- Package Delta : `io.delta:delta-spark_2.12:3.2.0`, avec les extensions `DeltaSparkSessionExtension` et `DeltaCatalog`.
- Les résultats des fenêtres glissante et session sont lus avec un sink `memory` et `spark.sql(...)`, car l'affichage du sink console n'apparaissait pas dans `docker logs`. Le résultat est le même et la capture est plus lisible.
- Gold écrit en `append` : une fenêtre n'est émise qu'une fois fermée par le watermark, donc les premières lignes n'apparaissent qu'environ 15 à 20 minutes après le démarrage.
- Spark ne valide pas ses offsets dans Kafka : le groupe de démonstration `demo-group` sert uniquement à illustrer `kafka-consumer-groups.sh`.
- Disque C: plein pendant la séance : Docker passe en lecture seule et le moteur se bloque. Remède : libérer au moins 10 Go, `wsl --shutdown`, puis relancer Docker Desktop. Ne jamais lancer `docker compose down -v` ni `docker system prune --volumes`, qui effacent les données MinIO.
- `mc` renvoyait `Access Denied` : `mc alias set local http://localhost:9000 minioadmin minioadmin` règle le problème.
- Avant de relancer le pipeline depuis zéro, supprimer par paires le dossier de données et son checkpoint (`silver/orders_clean` et `checkpoints/silver_orders_clean`, `gold` et `checkpoints/gold_kpi_city_10min`), sans toucher à `bronze/history` ni à `silver/orders_history`.

## Partie 6 : Analyse de graphes avec GraphFrames et GraphX

**Versions et dépendances :**
- Spark 3.5.3, Scala 2.12 (celui de Spark), Python 3.11 (image `quay.io/jupyter/pyspark-notebook:spark-3.5.3`).
- **GraphFrames 0.8.4-spark3.5-s_2.12** (`graphframes:graphframes:0.8.4-spark3.5-s_2.12`, chargé par `spark.jars.packages` depuis le dépôt Spark Packages). La version doit correspondre à la version de Spark et de Scala. Le module Python est embarqué dans le jar.
- **GraphX** : inclus dans Spark (`spark-graphx_2.12`), aucune dépendance à ajouter. `hadoop-aws:3.3.4` et `aws-java-sdk-bundle:1.12.262` pour lire MinIO.
- `networkx` (installé par `%pip install` dans le notebook) pour la visualisation.

**Fichiers :**
- `notebooks/partie6_graphframes.ipynb` : construction du graphe, degrés, motifs, composantes connexes, PageRank, exports Parquet, visualisation (PySpark + GraphFrames).
- `scala/graphx_fastfood.scala` : le même graphe en Scala avec GraphX (degrés, composantes connexes, PageRank).
- `scala/run_graphx.sh` : lance le script dans le conteneur Jupyter avec `spark-shell` sur le cluster.
- `notebooks/partie6_comparaison.ipynb` : comparaison GraphX / GraphFrames à partir des exports Parquet.

**Lancement :** exécuter `partie6_graphframes.ipynb` (session Spark gardée ouverte), puis `bash scala/run_graphx.sh` (le notebook limite sa session à 2 cœurs, GraphX utilise les 2 autres), puis `partie6_comparaison.ipynb`.

**Modèle du graphe** (construit à partir de `lake/silver/orders_history/` et de `restaurants.json`) :

| Sommets (type, préfixe) | Nombre |
|---|---|
| `customer` (`C:`) | 8 968 |
| `order` (`O:`) | 50 000 |
| `restaurant` (`R:`) | 200 |
| `courier` (`L:`) | 60 |
| **Total** | **59 228** |

| Arêtes | Nombre |
|---|---|
| `PLACED` (client → commande) | 50 000 |
| `FROM_RESTAURANT` (commande → restaurant) | 50 000 |
| `HANDLED_BY` (commande → livreur) | 50 000 |
| **Total** | **150 000** |

Le préfixe de type évite les collisions d'identifiants entre les quatre catégories. Les arêtes portent la ville, le statut final de la commande (statut du dernier événement) et l'horodatage de création. Contrôles avant construction : clés manquantes, doublons `(order_id, status)` et restaurants absents du référentiel ; après construction : **0 arête sans sommet**.

**Résultats GraphFrames (PySpark) :**
- **Degrés** : restaurants les plus sollicités `R-089` (Tanger, marocain, 289 commandes), `R-011` (Rabat, 281), `R-109` et `R-061` (Casablanca, 280). Livreurs : `L-CAS-06` (1 361 commandes), `L-CAS-02` (1 341) et `L-CAS-04` (1 337), tous à Casablanca. Clients : au plus 15 commandes (`C-05182`, `C-07438`).
- **Motifs de livraison** : `find("(c)-[p]->(o); (o)-[f]->(r); (o)-[h]->(l)")` filtré sur `PLACED`, `FROM_RESTAURANT` et `HANDLED_BY` retrouve **50 000 chemins**, soit un par commande.

| Ville | Commandes | Clients | Restaurants | Livreurs | Commandes par livreur |
|---|---|---|---|---|---|
| Casablanca | 19 826 | 8 033 | 79 | 15 | 1 321,7 |
| Rabat | 12 866 | 6 833 | 52 | 15 | 857,7 |
| Marrakech | 10 539 | 6 177 | 42 | 15 | 702,6 |
| Tanger | 6 769 | 4 813 | 27 | 15 | 451,3 |

- **Concentrations à vérifier** : par ville, un livreur dont le nombre de commandes s'écarte de plus de 2 écarts-types de la moyenne est signalé : `L-TAN-08` (498 contre 451,3 en moyenne, z = 2,07) et `L-CAS-06` (1 361 contre 1 321,7, z = 2,02). Le premier restaurant de chaque ville pèse de 1,41 % (Casablanca, `R-061`) à 4,27 % (Tanger, `R-089`) des commandes de la ville, et seuls 8 couples client-restaurant dépassent 3 commandes.
- **Composantes connexes** : **1 seule composante de 59 228 sommets** (les clients commandent dans toutes les villes, ce qui relie tout le graphe).
- **PageRank** (10 itérations, probabilité de réinitialisation 0,15) : `R-089`, `R-011`, `R-061`, `R-003`, `R-109` en tête.

**Résultats GraphX (Scala)** : mêmes données Parquet, identifiants texte convertis en `VertexId` numériques (`Long`) par `zipWithIndex`, puis `Graph(verticesRDD, edgesRDD)`. Mêmes degrés, 1 composante connexe de 59 228 sommets et même top PageRank.

**Comparaison GraphX / GraphFrames :**

| Mesure | GraphFrames | GraphX |
|---|---|---|
| Sommets avec un degré différent (sous-ensemble de 10 000 commandes, 16 344 sommets) | 0 | 0 |
| Sommets avec un degré différent (graphe complet, 59 228 sommets) | 0 | 0 |
| Degrés, sous-ensemble | 0,66 s | 0,63 s |
| PageRank, 10 itérations | 11,6 s | 2,34 s |
| Composantes connexes, graphe complet | 19,89 s | 2,61 s |
| Top 10 restaurants PageRank en commun | 10 / 10 | 10 / 10 |

- **Programmation** : GraphFrames s'écrit en PySpark avec des DataFrames (colonnes `id`, `src`, `dst`, jointures, SQL, et `find()` pour les motifs, que GraphX n'a pas). GraphX s'écrit en Scala avec des RDD : les identifiants doivent être numériques (`Long`), les attributs sont dans des tuples, et les jointures se font à la main.
- **Temps** : à ces volumes, GraphX est plus rapide pour PageRank et les composantes connexes. L'écart vient probablement des conversions DataFrame, GraphX et DataFrame de GraphFrames, qui s'appuie sur GraphX pour ces calculs. Les mesures sont issues d'une seule exécution, sans répétition, et incluent la mise en cache : ce sont des ordres de grandeur et non un benchmark.

**Exports Parquet** (`lake/gold/graph_analysis/`, 17 dossiers) : `vertices`, `edges`, `degrees`, `top_restaurants`, `top_couriers`, `delivery_paths`, `city_summary`, `courier_concentration`, `components`, `pagerank_graphframes`, `graphframes_degrees_subset`, `graphframes_timings`, `graphx_degrees`, `graphx_components`, `graphx_pagerank`, `graphx_degrees_subset`, `graphx_timings`.

**Limites d'interprétation :**
- Une centralité élevée (degré, PageRank) reflète le volume de commandes, pas une fraude ni un retard. Les deux livreurs signalés (z proche de 2) sont attendus par simple hasard sur 60 livreurs : ce sont des signaux à vérifier, pas des anomalies prouvées.
- L'écart entre villes vient surtout de l'offre : un livreur de Casablanca traite en moyenne près de 3 fois plus de commandes qu'un livreur de Tanger. C'est le signal utile pour réaffecter des livreurs.
- Les données sont simulées : identifiants clients et livreurs tirés au hasard, ce qui explique le graphe très homogène et la composante connexe unique.
- Le PageRank est calculé sur un graphe orienté dont les restaurants et les livreurs sont des puits (sans arête sortante) : il reflète surtout le degré entrant.

**Preuves** (dossier `screenshots/`) :
- `31_graphe_modele.png` : sommets et arêtes par type
- `32_graphframes_degres.png` : top restaurants, livreurs et clients
- `33a_graphframes_chemins.png` et `33b_graphframes_par_ville.png` : motifs de livraison, tableau par ville, livreurs à vérifier
- `34_graphframes_cc_pagerank.png` : composantes connexes et PageRank (GraphFrames)
- `35_graphx_centralite.png` : degrés, composantes connexes et PageRank (GraphX, terminal)
- `36_comparaison_degres.png` et `36b_comparaison_temps.png` : comparaison des degrés (0 différence) et des temps
- `37_graphe_par_ville.png` : visualisation d'un restaurant et de 12 commandes pour chaque ville
- `38_mc_ls_graph_analysis.png` : exports Parquet dans MinIO

**Notes techniques :**
- **Composantes connexes de GraphFrames** : l'algorithme par défaut a fait dépasser la mémoire du Driver (1 Go, `OutOfMemoryError: Java heap space`). Nous utilisons `connectedComponents(algorithm="graphx")`, donc cette étape s'appuie sur GraphX côté GraphFrames.
- **Numérotation GraphX** : `zipWithIndex` doit donner le même index aux sommets et aux arêtes. Une première version, sans tri ni cache, a produit des index décalés sur le cluster (tous les restaurants à 1 commande). Elle est corrigée par un tri sur `id` et un `cache()`, et le script vérifie que la somme des degrés entrants des restaurants et des livreurs vaut le nombre de commandes (50 000).
- **Ressources** : le notebook limite sa session à 2 cœurs (`spark.cores.max = 2`) pour laisser 2 cœurs à `spark-shell`. Après un redémarrage de Docker, vérifier que les 2 Workers sont `ALIVE` avant de lancer une session.
- **Disque** : le disque virtuel de Docker atteignait 40 Go. Libérer au moins 5 Go sur C: avant les calculs et arrêter Docker ensuite (`docker compose stop`).