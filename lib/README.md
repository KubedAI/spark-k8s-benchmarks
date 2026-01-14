# Library Dependencies

This directory is for **local development only**. JAR files are NOT committed to git.

## For Local Development

If you want to build/test locally, you need to build the spark-sql-perf dependency first:

```bash
# Run the helper script
./build-spark-sql-perf.sh
```

This will:
1. Clone spark-sql-perf (support-tpcds-v4.0 branch)
2. Build the JAR
3. Copy it to this directory

Then you can build the benchmark:

```bash
sbt clean assembly
```

## For Docker/Kubernetes

When building the Docker image, the spark-sql-perf JAR is built automatically in Stage 1 of the multi-stage Dockerfile. You don't need to pre-build anything.

```bash
cd docker
docker build -f Dockerfile-spark352-rapids25-tpcds4-cuda12-9 .
```

## Why Not Committed?

Binary JAR files should never be committed to git repositories:
- Bloats repository size
- Difficult to track changes
- Build reproducibility issues

Instead, dependencies are built from source during the Docker build process.
