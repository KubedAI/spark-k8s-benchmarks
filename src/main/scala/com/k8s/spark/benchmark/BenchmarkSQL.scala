package com.k8s.spark.benchmark

import com.databricks.spark.sql.perf.tpcds.{TPCDS, TPCDSTables}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.log4j.{Level, LogManager}
import scala.util.Try

/**
 * TPC-DS Benchmark SQL Runner for Kubernetes
 *
 * Runs TPC-DS 4.0 queries against a pre-generated dataset.
 *
 * Usage:
 *   spark-submit --class com.k8s.spark.benchmark.BenchmarkSQL \
 *     benchmark.jar <dataDir> <resultLocation> <dsdgenDir> [format] [scaleFactor] [iterations] [optimizeQueries] [filterQueries] [onlyWarn]
 *
 * Args:
 *   dataDir: S3/HDFS path to TPC-DS data (e.g., s3://bucket/TPCDS-TEST-1TB/)
 *   resultLocation: S3/HDFS path for results (e.g., s3://bucket/results/)
 *   dsdgenDir: Path to dsdgen binary directory (usually /opt/tpcds-kit/tools)
 *   format: Data format (default: parquet)
 *   scaleFactor: Dataset size in GB (default: 1)
 *   iterations: Number of iterations to run (default: 3)
 *   optimizeQueries: Enable CBO (default: false)
 *   filterQueries: Comma-separated query names to run (default: all, e.g., "q1,q2,q3")
 *   onlyWarn: Set log level to WARN only (default: false)
 */
object BenchmarkSQL {

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "Usage: BenchmarkSQL <dataDir> <resultLocation> <dsdgenDir> [format] [scaleFactor] [iterations] [optimizeQueries] [filterQueries] [onlyWarn]")

    val tpcdsDataDir = args(0)
    val resultLocation = args(1)
    val dsdgenDir = args(2)
    val format = Try(args(3).toString).getOrElse("parquet")
    val scaleFactor = Try(args(4).toString).getOrElse("1")
    val iterations = Try(args(5).toInt).getOrElse(3)
    val optimizeQueries = Try(args(6).toBoolean).getOrElse(false)
    val filterQueries = Try(args(7).toString).getOrElse("")
    val onlyWarn = Try(args(8).toBoolean).getOrElse(false)
    val icebergDatabase = Try(args(9).toString).getOrElse("")

    val databaseName = "tpcds_db"
    val timeout = 24 * 60 * 60 // 24 hours

    println("=" * 80)
    println("TPC-DS 4.0 Benchmark Configuration")
    println("=" * 80)
    println(s"Data Directory    : $tpcdsDataDir")
    println(s"Result Location   : $resultLocation")
    println(s"Dsdgen Directory  : $dsdgenDir")
    println(s"Format            : $format")
    println(s"Scale Factor      : $scaleFactor GB")
    println(s"Iterations        : $iterations")
    println(s"Optimize Queries  : $optimizeQueries")
    println(s"Filter Queries    : ${if (filterQueries.isEmpty) "ALL" else filterQueries}")
    println(s"Log Level         : ${if (onlyWarn) "WARN" else "INFO"}")
    println(s"Iceberg Database  : ${if (icebergDatabase.isEmpty) "N/A" else icebergDatabase}")
    println("=" * 80)

    val spark = SparkSession
      .builder
      .appName(s"TPC-DS 4.0 Benchmark ${scaleFactor}GB")
      .getOrCreate()

    if (onlyWarn) {
      LogManager.getLogger("org").setLevel(Level.WARN)
    }

    // Create TPC-DS tables
    val tables = new TPCDSTables(
      spark.sqlContext,
      dsdgenDir = dsdgenDir,
      scaleFactor = scaleFactor,
      useDoubleForDecimal = false,
      useStringForDate = false
    )

    // Create tables (temporary or external with CBO)
    if (format == "iceberg") {
      require(icebergDatabase.nonEmpty, "Iceberg format requires icebergDatabase argument (arg 10)")
      println(s"Using Iceberg database: $icebergDatabase")
      spark.sql(s"USE $icebergDatabase")
      if (optimizeQueries) {
        spark.conf.set("spark.sql.cbo.enabled", "true")
        println("Cost-Based Optimization (CBO) enabled")
      }
    } else if (optimizeQueries) {
      println(s"Creating external tables in database: $databaseName")
      Try(spark.sql(s"CREATE DATABASE $databaseName"))
      tables.createExternalTables(tpcdsDataDir, format, databaseName, overwrite = true, discoverPartitions = true)
      tables.analyzeTables(databaseName, format, analyzeColumns = true)
      spark.conf.set("spark.sql.cbo.enabled", "true")
      println("Cost-Based Optimization (CBO) enabled")
    } else {
      println("Creating temporary tables (no CBO)")
      tables.createTemporaryTables(tpcdsDataDir, format)
    }

    // Initialize TPC-DS benchmark
    val tpcds = new TPCDS(spark.sqlContext)

    // Select queries to run (TPC-DS 4.0)
    val queries = if (filterQueries.isEmpty) {
      println(s"Running all ${tpcds.tpcds4_0Queries.size} TPC-DS 4.0 queries")
      tpcds.tpcds4_0Queries
    } else {
      val queryNames = filterQueries.split(",").map(_.trim).toSeq
      val filtered = tpcds.tpcds4_0Queries.filter(q => {
        val baseName = q.name.split("-")(0) // Extract "q1" from "q1-v4.0"
        queryNames.contains(baseName) || queryNames.contains(q.name)
      })
      println(s"Running ${filtered.size} filtered queries: ${filtered.map(_.name).mkString(", ")}")
      filtered
    }

    require(queries.nonEmpty, s"No queries matched filter: $filterQueries")

    println(s"Starting benchmark with ${queries.size} queries × $iterations iterations")
    println("=" * 80)

    // Run benchmark experiment
    val startTime = System.currentTimeMillis()
    val experiment = tpcds.runExperiment(
      queries,
      iterations = iterations,
      resultLocation = resultLocation,
      forkThread = true
    )

    experiment.waitForFinish(timeout)
    val endTime = System.currentTimeMillis()
    val totalSeconds = (endTime - startTime) / 1000.0

    println("=" * 80)
    println(s"Benchmark completed in ${totalSeconds / 60.0} minutes")
    println("=" * 80)

    // Read and display results
    val resultPath = experiment.resultPath
    println(s"Reading results from: $resultPath")

    val specificResultTable = spark.read.json(resultPath)
    println("\nDetailed Results:")
    specificResultTable.show(truncate = false)

    // Process and aggregate results
    val result = specificResultTable
      .withColumn("result", explode(col("results")))
      .withColumn("executionSeconds", col("result.executionTime") / 1000.0)
      .withColumn("queryName", col("result.name"))

    println("\nPer-Iteration Results:")
    result.select("iteration", "queryName", "executionSeconds")
      .orderBy("queryName", "iteration")
      .show(200, truncate = false)

    // Aggregate statistics per query
    val aggResults = result.groupBy("queryName").agg(
      callUDF("percentile", col("executionSeconds").cast("double"), lit(0.5)).as("medianRuntimeSeconds"),
      callUDF("min", col("executionSeconds").cast("double")).as("minRuntimeSeconds"),
      callUDF("max", col("executionSeconds").cast("double")).as("maxRuntimeSeconds")
    ).orderBy(col("queryName"))

    println("\nAggregated Results (Median/Min/Max):")
    aggResults.show(200, truncate = false)

    // Save aggregated results
    val summaryPath = s"$resultPath/summary.csv"
    aggResults.repartition(1).write.mode("overwrite").csv(summaryPath)
    println(s"\nSummary CSV saved to: $summaryPath")

    // Calculate overall statistics
    val totalQueries = queries.size * iterations
    val avgQueryTime = result.agg(avg("executionSeconds")).first().getDouble(0)

    println("\n" + "=" * 80)
    println("Benchmark Summary")
    println("=" * 80)
    println(f"Total Queries Executed : $totalQueries")
    println(f"Average Query Time     : $avgQueryTime%.2f seconds")
    println(f"Total Benchmark Time   : ${totalSeconds / 60.0}%.2f minutes")
    println(f"TPC-DS Version         : 4.0")
    println(f"Result Location        : $resultPath")
    println("=" * 80)

    spark.stop()
  }
}
