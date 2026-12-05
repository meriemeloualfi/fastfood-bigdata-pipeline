// Partie 6 : GraphX (Scala / RDD) sur le graphe clients - commandes - restaurants - livreurs.
// Lancement : voir scala/run_graphx.sh (spark-shell dans le conteneur jupyter).
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag
import spark.implicits._

val base      = sys.props.getOrElse("fastfood.base", "s3a://lake")
val restoPath = sys.props.getOrElse("fastfood.resto", "file:///home/jovyan/data/restaurants.json")
val subsetMax = sys.props.getOrElse("fastfood.subset", "10000").toInt
val out       = s"$base/gold/graph_analysis"
val timings   = ArrayBuffer[(String, String, Double)]()

def chrono[R](nom: String)(bloc: => R): R = {
  val t0 = System.nanoTime()
  val r  = bloc
  val d  = math.round((System.nanoTime() - t0) / 1e7) / 100.0
  timings += (("GraphX", nom, d))
  println(s"$nom : $d s")
  r
}

// 1. Lecture des memes donnees Parquet (couche Silver) et du referentiel
val silver = spark.read.parquet(s"$base/silver/orders_history/")
val restos = spark.read.schema("restaurant_id STRING, name STRING, city STRING, category STRING, latitude DOUBLE, longitude DOUBLE").json(restoPath)
val cles   = Seq("order_id", "customer_id", "restaurant_id", "courier_id")

// une ligne par commande : statut final = statut du dernier evenement
val orders = silver.na.drop(cles).dropDuplicates("order_id", "status").groupBy("order_id").agg(
  first("customer_id").as("customer_id"), first("restaurant_id").as("restaurant_id"),
  first("courier_id").as("courier_id"), first("city").as("city"),
  max_by(col("status"), col("event_time")).as("status"), min("event_time").as("event_time")).cache()
println(s"commandes : ${orders.count()}")

// 2. Construction du graphe : identifiants texte prefixes -> VertexId numeriques (Long) uniques
def buildGraph(o: DataFrame, r: DataFrame): Graph[(String, String), String] = {
  def pre(p: String, c: String) = concat(lit(p), col(c))
  val vDf = o.select(pre("C:", "customer_id").as("id"), lit("customer").as("type")).distinct().
    union(o.select(pre("O:", "order_id").as("id"), lit("order").as("type"))).
    union(r.select(pre("R:", "restaurant_id").as("id"), lit("restaurant").as("type"))).
    union(o.select(pre("L:", "courier_id").as("id"), lit("courier").as("type")).distinct()).distinct().orderBy("id")
  // zipWithIndex doit donner le MEME index aux sommets et aux aretes : tri par id (ordre total) et cache,
  // sinon l'ordre des lignes peut changer entre deux evaluations sur un cluster et les indices sont decales.
  val withIdx: RDD[((String, String), Long)] = vDf.rdd.map(x => (x.getString(0), x.getString(1))).zipWithIndex().cache()
  withIdx.count()
  val vertices: RDD[(VertexId, (String, String))] = withIdx.map { case ((id, tp), idx) => (idx, (id, tp)) }
  val idMap: RDD[(String, Long)] = withIdx.map { case ((id, _), idx) => (id, idx) }

  val eDf = o.select(pre("C:", "customer_id").as("src"), pre("O:", "order_id").as("dst"), lit("PLACED").as("rel")).
    union(o.select(pre("O:", "order_id"), pre("R:", "restaurant_id"), lit("FROM_RESTAURANT"))).
    union(o.select(pre("O:", "order_id"), pre("L:", "courier_id"), lit("HANDLED_BY"))).distinct()
  val edges: RDD[Edge[String]] = eDf.rdd.map(x => (x.getString(0), (x.getString(1), x.getString(2)))).
    join(idMap).map { case (_, ((dst, rel), sIdx)) => (dst, (sIdx, rel)) }.
    join(idMap).map { case (_, ((sIdx, rel), dIdx)) => Edge(sIdx, dIdx, rel) }
  Graph(vertices, edges)
}

val graph = buildGraph(orders, restos).cache()
println(s"sommets : ${graph.numVertices} | aretes : ${graph.numEdges}")

// 3. Degres : restaurants et livreurs les plus sollicites
def withAttr[T: ClassTag](v: VertexRDD[T]) = v.join(graph.vertices).map { case (_, (x, (id, tp))) => (id, tp, x) }
val degFull = withAttr(graph.degrees).toDF("id", "type", "degree")
val inDeg   = withAttr(graph.inDegrees).toDF("id", "type", "inDegree")
val nOrders   = orders.count()
val sumResto  = inDeg.filter($"type" === "restaurant").agg(sum("inDegree")).first().getLong(0)
val sumCourier = inDeg.filter($"type" === "courier").agg(sum("inDegree")).first().getLong(0)
println(s"controle : commandes = $nOrders | somme inDegree restaurants = $sumResto | livreurs = $sumCourier")
if (sumResto != nOrders || sumCourier != nOrders) { println("ERREUR : graphe incoherent, arret."); System.exit(1) }
println("Top 10 restaurants (inDegree) :")
inDeg.filter($"type" === "restaurant").orderBy(desc("inDegree")).show(10, false)
println("Top 10 livreurs (inDegree) :")
inDeg.filter($"type" === "courier").orderBy(desc("inDegree")).show(10, false)

// 4. Composantes connexes
val cc = chrono("connectedComponents_complet") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
val sizes = cc.map { case (_, comp) => (comp, 1L) }.reduceByKey(_ + _)
println(s"composantes connexes : ${sizes.count()} | plus grande : ${sizes.map(_._2).max()}")
val ccDf = cc.join(graph.vertices).map { case (_, (comp, (id, _))) => (id, comp) }.toDF("id", "component")

// 5. PageRank (statique, 10 iterations, comme GraphFrames maxIter = 10)
val pr = chrono("pageRank_10_iterations") { val p = graph.staticPageRank(10, 0.15).vertices.cache(); p.count(); p }
val prDf = withAttr(pr).toDF("id", "type", "pagerank")
println("Top restaurants par PageRank :")
prDf.filter($"type" === "restaurant").orderBy(desc("pagerank")).show(10, false)

// 6. Sous-ensemble commun avec GraphFrames : ORD-0000001 a ORD-00<subsetMax>
val subOrders = orders.filter(col("order_id") <= f"ORD-$subsetMax%07d")
val graphSub  = buildGraph(subOrders, restos).cache()
val degSub    = chrono("degrees_sous_ensemble") { val d = graphSub.degrees.cache(); d.count(); d }
val degSubDf  = degSub.join(graphSub.vertices).map { case (_, (d, (id, _))) => (id, d) }.toDF("id", "degree")
println(s"sous-ensemble : sommets ${graphSub.numVertices} | aretes ${graphSub.numEdges}")

// 7. Export Parquet
def export(df: DataFrame, nom: String): Unit = { df.write.mode("overwrite").parquet(s"$out/$nom"); println(s"ecrit : $nom") }
export(degFull, "graphx_degrees")
export(ccDf, "graphx_components")
export(prDf, "graphx_pagerank")
export(degSubDf, "graphx_degrees_subset")
export(timings.toSeq.toDF("outil", "traitement", "secondes"), "graphx_timings")

System.exit(0)