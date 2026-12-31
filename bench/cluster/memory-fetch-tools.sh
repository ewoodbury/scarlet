#!/bin/sh
# Download the pinned DuckDB CLI and Spark distribution onto a staging directory.
# The bench pod runs these files. They are not Scarlet dependencies.
#   memory-fetch-tools.sh [staging-dir]
set -eu

STAGE=${1:-${MEMORY_TOOLS_STAGE:-/data/opencode-state/memory-1183/tools}}
JAVA_SRC=${SPARK_QUERY_JAVA:-$(CDPATH= cd -- "$(dirname "$0")" && pwd)/SparkQuery.java}
DUCK_URL=https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-cli-linux-amd64.tar.gz
DUCK_SHA=b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca
SPARK_URL=https://archive.apache.org/dist/spark/spark-4.3.0/spark-4.3.0-bin-hadoop3.tgz
SPARK_SHA=51a2473d09c74b6b755d3c4158275922fe4fed9c3801d9e48ade6083dc03b45693274020fe0fcf2be2a607a6a828f7159f78609ef913049e98c1882d2d0aab5f
SPARK_NAME=spark-4.3.0-bin-hadoop3

mkdir -p "$STAGE"
cd "$STAGE"

fetch() {
  url=$1
  dest=$2
  if [ -f "$dest" ]; then
    return 0
  fi
  echo "fetch $dest"
  curl -fL --retry 3 -o "$dest.partial" "$url"
  mv "$dest.partial" "$dest"
}

fetch "$DUCK_URL" duckdb-cli-linux-amd64.tar.gz
echo "$DUCK_SHA  duckdb-cli-linux-amd64.tar.gz" | sha256sum -c
if [ ! -x "$STAGE/duckdb" ]; then
  tar -xzf duckdb-cli-linux-amd64.tar.gz -C "$STAGE"
fi
[ -f "$STAGE/duckdb" ] || { echo "memory-fetch-tools: duckdb binary missing" >&2; exit 1; }
chmod +x "$STAGE/duckdb"

# A download started by an earlier curl may still be renaming the partial file.
while [ -f "$SPARK_NAME.tgz.partial" ]; do
  sleep 5
done
fetch "$SPARK_URL" "$SPARK_NAME.tgz"
got=$(sha512sum "$SPARK_NAME.tgz" | awk '{ print $1 }')
if [ "$got" != "$SPARK_SHA" ]; then
  echo "memory-fetch-tools: spark sha512 $got" >&2
  echo "memory-fetch-tools: expected       $SPARK_SHA" >&2
  exit 1
fi
if [ ! -x "$STAGE/spark/bin/spark-submit" ]; then
  tar -xzf "$SPARK_NAME.tgz"
  rm -rf spark
  mv "$SPARK_NAME" spark
fi

[ -f "$JAVA_SRC" ] || { echo "memory-fetch-tools: missing $JAVA_SRC" >&2; exit 1; }
rm -rf "$STAGE/spark-classes"
mkdir -p "$STAGE/spark-classes"
cp=$(find "$STAGE/spark/jars" -name '*.jar' | tr '\n' ':')
javac --release 21 -cp "$cp" -d "$STAGE/spark-classes" "$JAVA_SRC"
jar cf "$STAGE/spark-query.jar" -C "$STAGE/spark-classes" .
jar tf "$STAGE/spark-query.jar" | grep -q '^SparkQuery.class$'
{
  echo "duckdb_sha256=$DUCK_SHA"
  echo "spark_sha512=$SPARK_SHA"
  echo "spark_archive=$SPARK_NAME.tgz"
  sha256sum "$STAGE/spark-query.jar"
} > "$STAGE/VERSIONS"
# uid 1000 has no name in the bench image. Spark's Hadoop login refuses that.
cat > "$STAGE/passwd" <<'EOF'
root:x:0:0:root:/root:/bin/sh
spark:x:1000:1000:spark:/work:/bin/sh
EOF
cat > "$STAGE/group" <<'EOF'
root:x:0:
spark:x:1000:
EOF
echo "tools ready in $STAGE"
