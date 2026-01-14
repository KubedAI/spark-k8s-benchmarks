package com.k8s.spark.benchmark

import com.databricks.spark.sql.perf.tpcds.TPCDSTables
import org.apache.spark.sql.SparkSession
import scala.util.Try

/**
 * TPC-DS Data Generation for Kubernetes
 *
 * Generates TPC-DS dataset at specified scale factor.
 *
 * Usage:
 *   spark-submit --class com.k8s.spark.benchmark.DataGeneration \
 *     benchmark.jar <outputLocation> <dsdgenDir> <scaleFactor> [format] [overwrite] [partitionTables] [numPartitions]
 *
 * Args:
 *   outputLocation: S3/HDFS path for generated data (e.g., s3://bucket/TPCDS-TEST-1TB/)
 *   dsdgenDir: Path to dsdgen binary directory (usually /opt/tpcds-kit/tools)
 *   scaleFactor: Dataset size in GB (e.g., 1, 10, 100, 1000)
 *   format: Output format (default: parquet, options: parquet, orc, csv)
 *   overwrite: Overwrite existing data (default: false)
 *   partitionTables: Partition large tables (default: true)
 *   numPartitions: Number of partitions for parallel generation (default: 100)
 */
object DataGeneration {

  def main(args: Array[String]): Unit = {
    require(args.length >= 3, "Usage: DataGeneration <outputLocation> <dsdgenDir> <scaleFactor> [format] [overwrite] [partitionTables] [numPartitions]")

    val outputLocation = args(0)
    val dsdgenDir = args(1)
    val scaleFactor = args(2)
    val format = Try(args(3).toString).getOrElse("parquet")
    val overwrite = Try(args(4).toBoolean).getOrElse(false)
    val partitionTables = Try(args(5).toBoolean).getOrElse(true)
    val numPartitions = Try(args(6).toInt).getOrElse(100)

    println("=" * 80)
    println("TPC-DS Data Generation Configuration")
    println("=" * 80)
    println(s"Output Location     : $outputLocation")
    println(s"Dsdgen Directory    : $dsdgenDir")
    println(s"Scale Factor        : $scaleFactor GB")
    println(s"Format              : $format")
    println(s"Overwrite           : $overwrite")
    println(s"Partition Tables    : $partitionTables")
    println(s"Num Partitions      : $numPartitions")
    println("=" * 80)

    val spark = SparkSession
      .builder
      .appName(s"TPC-DS Data Generation ${scaleFactor}GB")
      .getOrCreate()

    // Set partitions for parallel generation
    spark.conf.set("spark.sql.shuffle.partitions", numPartitions.toString)

    val tables = new TPCDSTables(
      spark.sqlContext,
      dsdgenDir = dsdgenDir,
      scaleFactor = scaleFactor,
      useDoubleForDecimal = false,
      useStringForDate = false
    )

    println(s"Starting TPC-DS data generation at scale factor ${scaleFactor}GB")
    println("This may take a while depending on cluster size and scale factor...")
    println("=" * 80)

    val startTime = System.currentTimeMillis()

    tables.genData(
      location = outputLocation,
      format = format,
      overwrite = overwrite,
      partitionTables = partitionTables,
      clusterByPartitionColumns = partitionTables,
      filterOutNullPartitionValues = false,
      tableFilter = "",
      numPartitions = numPartitions
    )

    val endTime = System.currentTimeMillis()
    val totalMinutes = (endTime - startTime) / 60000.0

    println("=" * 80)
    println(s"Data generation completed in ${totalMinutes} minutes")
    println(s"Output location: $outputLocation")
    println("=" * 80)

    // Show table sizes
    println("\nGenerated Table Sizes:")
    val tableNames = Seq(
      "call_center", "catalog_page", "catalog_returns", "catalog_sales",
      "customer", "customer_address", "customer_demographics", "date_dim",
      "household_demographics", "income_band", "inventory", "item",
      "promotion", "reason", "ship_mode", "store", "store_returns",
      "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
      "web_sales", "web_site"
    )

    tableNames.foreach { tableName =>
      val tablePath = s"$outputLocation/$tableName"
      try {
        val df = spark.read.format(format).load(tablePath)
        val count = df.count()
        println(f"  $tableName%-30s : $count%,d rows")
      } catch {
        case e: Exception => println(s"  $tableName%-30s : Error reading table - ${e.getMessage}")
      }
    }

    println("\n" + "=" * 80)
    println("Data generation summary:")
    println(f"  Scale Factor   : ${scaleFactor}GB")
    println(f"  Format         : $format")
    println(f"  Location       : $outputLocation")
    println(f"  Duration       : ${totalMinutes}%.2f minutes")
    println("=" * 80)

    spark.stop()
  }
}
