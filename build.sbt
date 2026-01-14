name := "spark-k8s-benchmarks"

organization := "com.k8s.spark"

version := "1.0.0"

scalaVersion := "2.12.18"

val sparkVersion = "3.5.2"

// Spark dependencies (provided - will be available in the Spark runtime)
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-hive" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-mllib" % sparkVersion % "provided"
)

// Additional dependencies
libraryDependencies ++= Seq(
  "com.github.scopt" %% "scopt" % "3.7.1",
  "org.yaml" % "snakeyaml" % "2.2"
)

// Include JARs from lib/ directory (spark-sql-perf)
Compile / unmanagedJars := (Compile / unmanagedBase).value.listFiles().filter(_.getName.endsWith(".jar")).toSeq.classpath

// Assembly settings for fat JAR
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => xs match {
    case "MANIFEST.MF" :: Nil => MergeStrategy.discard
    case "services" :: _ => MergeStrategy.concat
    case _ => MergeStrategy.discard
  }
  case "reference.conf" => MergeStrategy.concat
  case _ => MergeStrategy.first
}

assembly / assemblyJarName := s"${name.value}-assembly-${version.value}.jar"

// Exclude Spark dependencies from assembly JAR (they're provided)
assembly / assemblyExcludedJars := {
  val cp = (assembly / fullClasspath).value
  cp.filter { f =>
    f.data.getName.contains("spark-") ||
    f.data.getName.contains("hadoop-") ||
    f.data.getName.contains("scala-")
  }
}

// Java options for compilation
javacOptions ++= Seq("-source", "17", "-target", "17")

// Scala options
scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked"
)
