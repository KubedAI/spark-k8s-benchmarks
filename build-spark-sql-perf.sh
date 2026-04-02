#!/bin/bash
set -e

# Script to build spark-sql-perf library with TPC-DS 4.0 support
# This JAR is required for the benchmark to run

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="/tmp/spark-sql-perf-build"
LIB_DIR="${SCRIPT_DIR}/lib"

echo "=========================================="
echo "Building spark-sql-perf with TPC-DS 4.0"
echo "=========================================="

# Clean previous build
if [ -d "$BUILD_DIR" ]; then
  echo "Cleaning previous build directory..."
  rm -rf "$BUILD_DIR"
fi

# Clone the repository
echo "Cloning spark-sql-perf (support-iceberg-tpcds-v4.0 branch)..."
git clone --depth 1 --branch support-iceberg-tpcds-v4.0 \
  https://github.com/KubedAI/spark-sql-perf.git \
  "$BUILD_DIR"

cd "$BUILD_DIR"

# Create minimal build.sbt
echo "Creating build configuration..."
cat > build.sbt <<'EOF'
name := "spark-sql-perf"
organization := "com.databricks"
scalaVersion := "2.12.18"
crossScalaVersions := Seq("2.12.18")

val sparkVer = "3.5.2"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql"   % sparkVer % "provided",
  "org.apache.spark" %% "spark-hive"  % sparkVer % "provided",
  "org.apache.spark" %% "spark-mllib" % sparkVer % "provided",
  "com.github.scopt" %% "scopt"       % "3.7.1",
  "com.twitter"     %% "util-jvm"    % "6.45.0" % "provided",
  "org.scalatest"   %% "scalatest"   % "3.0.5" % Test,
  "org.yaml"        %  "snakeyaml"   % "2.2"
)
EOF

# Configure SBT
echo "sbt.version=1.9.9" > project/build.properties

rm -f project/plugins.sbt
echo 'addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.1.5")' > project/plugins.sbt

# Configure Maven repositories
mkdir -p ~/.sbt
cat > ~/.sbt/repositories <<'REPOS'
[repositories]
local
maven-central: https://repo1.maven.org/maven2/
typesafe-ivy-releases: https://repo.scala-sbt.org/scalasbt/sbt-plugin-releases/, [organization]/[module]/(scala_[scalaVersion]/)(sbt_[sbtVersion]/)[revision]/[type]s/[artifact](-[classifier]).[ext]
REPOS

# Build the JAR
echo "Building spark-sql-perf JAR..."
sbt -Dsbt.override.build.repos=true -batch clean package

# Find and copy the JAR
JAR_FILE=$(find target/scala-2.12 -name "spark-sql-perf*.jar" | grep -v javadoc | grep -v sources | head -1)

if [ -z "$JAR_FILE" ]; then
  echo "ERROR: JAR file not found in target/scala-2.12/"
  exit 1
fi

echo "Copying JAR to $LIB_DIR..."
mkdir -p "$LIB_DIR"
cp "$JAR_FILE" "$LIB_DIR/"

# Get JAR filename
JAR_NAME=$(basename "$JAR_FILE")

echo "=========================================="
echo "Build completed successfully!"
echo "=========================================="
echo "JAR Location: $LIB_DIR/$JAR_NAME"
echo ""
echo "Next steps:"
echo "  1. cd $SCRIPT_DIR"
echo "  2. sbt clean assembly"
echo "  3. Run benchmark with generated JAR"
echo "=========================================="

# Cleanup
cd "$SCRIPT_DIR"
rm -rf "$BUILD_DIR"

echo "Build directory cleaned up."
