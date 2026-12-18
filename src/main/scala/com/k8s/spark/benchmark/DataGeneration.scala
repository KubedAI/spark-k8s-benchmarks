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
 *     benchmark.jar <outputLocation> <dsdgenDir> <scaleFactor> [format] [overwrite] [partitionTables] [numPartitions] [icebergNamespace] [computeStats]
 *
 * Args:
 *   outputLocation: S3/HDFS path for generated data (e.g., s3://bucket/TPCDS-TEST-1TB/). Not used for iceberg.
 *   dsdgenDir: Path to dsdgen binary directory (usually /opt/tpcds-kit/tools)
 *   scaleFactor: Dataset size in GB (e.g., 1, 10, 100, 1000)
 *   format: Output format (default: parquet, options: parquet, orc, csv, text, iceberg)
 *   overwrite: Overwrite existing data (default: false)
 *   partitionTables: Partition large tables (default: true)
 *   numPartitions: Number of partitions for parallel generation (default: 100)
 *   icebergNamespace: <catalog>.<namespace> for the Iceberg tables (required for iceberg, e.g., glue_catalog.tpcds_sf1).
 *     The spark.sql.catalog.<catalog>.* settings must come from spark-submit.
 *   computeStats: Compute Iceberg table and partition statistics after each table (default: false)
 */
object DataGeneration {

  private val usage = "Usage: DataGeneration <outputLocation> <dsdgenDir> <scaleFactor> [format] [overwrite] " +
    "[partitionTables] [numPartitions] [icebergNamespace] [computeStats]"

  private val formats = Set("parquet", "orc", "csv", "text", "iceberg")

  // S3 Tables: lowercase letters, numbers and underscores, a letter or number at each end, no "aws" prefix.
  // Glue: 252 characters or fewer.
  private val icebergNamespacePattern = "^[A-Za-z_][A-Za-z0-9_]*\\.(?!aws)[a-z0-9]([a-z0-9_]{0,250}[a-z0-9])?$".r

  private def optionalArg[T](args: Array[String], index: Int, name: String, default: T)(parse: String => T): T = {
    if (args.length <= index) {
      default
    } else {
      Try(parse(args(index))).getOrElse {
        throw new IllegalArgumentException(s"Bad value for $name (argument ${index + 1}): '${args(index)}'. $usage")
      }
    }
  }

  def main(args: Array[String]): Unit = {
    require(args.length >= 3 && args.length <= 9, usage)

    val outputLocation = args(0)
    val dsdgenDir = args(1)
    val scaleFactor = args(2)
    val format = optionalArg(args, 3, "format", "parquet") { v =>
      require(formats.contains(v))
      v
    }
    val overwrite = optionalArg(args, 4, "overwrite", false)(_.toBoolean)
    val partitionTables = optionalArg(args, 5, "partitionTables", true)(_.toBoolean)
    val numPartitions = optionalArg(args, 6, "numPartitions", 100) { v =>
      val n = v.toInt
      require(n > 0)
      n
    }
    val icebergNamespace = optionalArg(args, 7, "icebergNamespace", "")(identity)
    val computeStats = optionalArg(args, 8, "computeStats", false)(_.toBoolean)
    val isIceberg = format == "iceberg"
    if (isIceberg) {
      require(icebergNamespacePattern.findFirstIn(icebergNamespace).isDefined,
        s"Iceberg format requires icebergNamespace (argument 8) as <catalog>.<namespace>. The namespace must " +
          s"have 1 to 252 lowercase letters, numbers or underscores, a letter or number at each end, and " +
          s"must not start with 'aws'. Got '$icebergNamespace'")
    }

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
    println(s"Iceberg Namespace   : ${if (isIceberg) icebergNamespace else "N/A"}")
    println(s"Compute Stats       : ${if (isIceberg) computeStats else "N/A"}")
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
      numPartitions = numPartitions,
      icebergNamespace = icebergNamespace,
      computeStats = computeStats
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
      try {
        val df = if (isIceberg) {
          spark.table(s"$icebergNamespace.$tableName")
        } else {
          spark.read.format(format).load(s"$outputLocation/$tableName")
        }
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
