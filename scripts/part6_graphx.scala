// ============================================================================
// Partie 6 (Étape 3) : Analyse de graphes SaaS Multi-Tenant avec GraphX (Scala)
// ============================================================================
// Compatible Apache Spark 3.5.x / Scala 2.12.18
//
// Lancement depuis spark-shell :
//   spark-shell --master local[*] -i scripts/part6_graphx.scala
//
// Ou dans le conteneur Docker Spark :
//   docker exec -i spark-master spark-shell --master spark://spark-master:7077 -i /workspace/scripts/part6_graphx.scala
// ============================================================================

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

val t0 = System.nanoTime()

val verticesPath = "lake/silver/graph_input/vertices"
val edgesPath    = "lake/silver/graph_input/edges"
val gfDegPath    = "lake/gold/graph_analysis/degrees"
val outGraphX    = "lake/gold/graph_analysis/graphx_metrics"

val verticesDF = spark.read.parquet(verticesPath).cache()
val edgesDF    = spark.read.parquet(edgesPath).cache()

// Exclure les éventuelles arêtes inter-tenant avant le calcul structurel par tenant
val vTenant = verticesDF.select(col("id"), col("vertex_id"), col("tenant_id"), col("type"), col("label"))

val cleanEdgesDF = edgesDF.alias("e")
  .join(vTenant.select(col("id").as("s_id"), col("vertex_id").as("src_vid"), col("tenant_id").as("src_tenant")), col("e.src") === col("s_id"))
  .join(vTenant.select(col("id").as("d_id"), col("vertex_id").as("dst_vid"), col("tenant_id").as("dst_tenant")), col("e.dst") === col("d_id"))
  .filter(col("src_tenant") === col("dst_tenant"))
  .select(col("src_vid"), col("dst_vid"), col("e.rel"), col("src_tenant").as("tenant_id"))
  .cache()

val tenants = verticesDF.select("tenant_id").distinct().collect().map(_.getString(0)).sorted

println("========================================================================")
println("PARTIE 6 : ANALYSE DE GRAPHES MULTI-TENANT AVEC GRAPHX (SCALA / RDD)")
println("========================================================================")

var allMetrics = Seq.empty[(String, Long, String, String, Int, Int, Int, Long, Double)]

for (tenant <- tenants) {
  val tVertsDF = vTenant.filter(col("tenant_id") === tenant)
  val tEdgesDF = cleanEdgesDF.filter(col("tenant_id") === tenant)

  // Construction des RDD GraphX (VertexId = Long)
  val verticesRDD: RDD[(VertexId, (String, String))] = tVertsDF.rdd.map { row =>
    (row.getAs[Long]("vertex_id"), (row.getAs[String]("id"), row.getAs[String]("type")))
  }

  val edgesRDD: RDD[Edge[String]] = tEdgesDF.rdd.map { row =>
    Edge(row.getAs[Long]("src_vid"), row.getAs[Long]("dst_vid"), row.getAs[String]("rel"))
  }

  val graph: Graph[(String, String), String] = Graph(verticesRDD, edgesRDD)

  // 1. Degrés (inDegrees, outDegrees, degrees)
  val inDeg  = graph.inDegrees
  val outDeg = graph.outDegrees
  val totDeg = graph.degrees

  // 2. Composantes connexes (Connected Components)
  val cc = graph.connectedComponents().vertices

  // 3. PageRank (centralité structurelle)
  val pr = graph.pageRank(0.001).vertices

  // Fusion des métriques par VertexId
  val joined = graph.vertices
    .leftOuterJoin(inDeg)
    .leftOuterJoin(outDeg)
    .leftOuterJoin(totDeg)
    .leftOuterJoin(cc)
    .leftOuterJoin(pr)
    .map { case (vid, (((((attrs, inO), outO), totO), ccO), prO)) =>
      val (strId, vType) = attrs
      (
        tenant,
        vid,
        strId,
        vType,
        inO.getOrElse(0),
        outO.getOrElse(0),
        totO.getOrElse(0),
        ccO.getOrElse(vid),
        BigDecimal(prO.getOrElse(0.0)).setScale(4, BigDecimal.RoundingMode.HALF_UP).toDouble
      )
    }
    .collect()

  println(s"\n--- Tenant $tenant : ${graph.numVertices} sommets, ${graph.numEdges} arêtes ---")
  println("Top 5 PageRank (centralité structurelle) :")
  joined.sortBy(-_._9).take(5).foreach { case (_, _, id, typ, inD, outD, deg, comp, rank) =>
    println(f"  $id%-22s | type=$typ%-8s | deg=$deg%2d (in=$inD%2d, out=$outD%2d) | cc=$comp%3d | pageRank=$rank%.4f")
  }

  allMetrics = allMetrics ++ joined
}

val metricsDF = allMetrics.toDF(
  "tenant_id", "vertex_id", "id", "type", "inDegree_gx", "outDegree_gx", "degree_gx", "component_id", "pageRank"
)

// Export Parquet partitionné par tenant_id dans lake/gold/graph_analysis/graphx_metrics/
metricsDF.write.mode("overwrite").partitionBy("tenant_id").parquet(outGraphX)

// Comparaison directe des degrés GraphX vs GraphFrames sur les mêmes sommets
if (new java.io.File(gfDegPath).exists()) {
  val gfDF = spark.read.parquet(gfDegPath)
    .select(col("id"), col("degree").as("degree_gf"), col("inDegree").as("inDegree_gf"), col("outDegree").as("outDegree_gf"))

  val cmpDF = metricsDF.join(gfDF, Seq("id"), "inner")
    .withColumn("diff_degree", col("degree_gx") - col("degree_gf"))

  val mismatches = cmpDF.filter(col("diff_degree") =!= 0).count()
  println(s"\n--- Comparaison GraphX vs GraphFrames : $mismatches divergence(s) de degré ---")
  cmpDF.select("tenant_id", "id", "type", "degree_gx", "degree_gf", "diff_degree", "pageRank")
    .orderBy(desc("degree_gx"))
    .show(12, truncate = false)
}

val elapsedSec = (System.nanoTime() - t0) / 1e9
println(f"\n[OK] GraphX terminé en $elapsedSec%.3f s -> $outGraphX")
System.exit(0)
