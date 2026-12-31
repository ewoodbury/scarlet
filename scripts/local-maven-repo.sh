#!/bin/sh
# Build one local Maven-layout repository that Maven, Gradle and sbt can all
# resolve Scarlet from, without publishing anywhere.
#
#   scripts/local-maven-repo.sh <output-folder>
#
# The script runs `sbt publish` with a command-line-only `publishTo`
# override, then writes a maven-metadata.xml for each artifact and each
# snapshot version, plus .md5 and .sha1 checksums. Coordinates are read
# from the published POMs, so nothing here hardcodes the group, artifact
# names or version. The version stays 0.1.0-SNAPSHOT; nothing is uploaded
# and no build file is changed.
#
# After it runs, print the consumption snippets for Maven, Gradle and sbt.
# Parquet is optional and is not in the umbrella artifact, so every
# consumer declares scarlet-parquet alongside scarlet.

set -eu

usage() {
  echo "usage: $0 <output-folder>" >&2
  exit 2
}

[ "$#" -eq 1 ] || usage
out=$1
case $out in
  /*) ;;
  *) out=$(pwd)/$out ;;
esac
mkdir -p "$out"

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# Publish into the folder through a command-line override only.
# Resolver.file writes Maven layout; this adds no publishTo to the build.
sbt -batch \
  "set ThisBuild / publishTo := Some(Resolver.file(\"local-maven-repo\", file(\"$out\")))" \
  publish

# --- Checksums -----------------------------------------------------------
# Consumers do not require checksums from a file repository, but they cost
# nothing and keep the folder honest. md5sum/sha256sum on Linux, shasum on
# macOS.
checksum_all() {
  for f in "$@"; do
    case $f in
      *.md5 | *.sha1 | */maven-metadata.xml) continue ;;
    esac
    if command -v md5sum >/dev/null 2>&1; then
      md5sum "$f" | awk '{print $1}' > "$f.md5"
    else
      openssl md5 "$f" | awk '{print $2}' > "$f.md5"
    fi
    if command -v sha1sum >/dev/null 2>&1; then
      sha1sum "$f" | awk '{print $1}' > "$f.sha1"
    elif command -v shasum >/dev/null 2>&1; then
      shasum -a 1 "$f" | awk '{print $1}' > "$f.sha1"
    else
      openssl sha1 "$f" | awk '{print $2}' > "$f.sha1"
    fi
  done
}

# --- Metadata ------------------------------------------------------------
# One maven-metadata.xml per artifact, and one per version directory.
# Coordinates come from the published POM, not from this script.
pom_field() {
  sed -n "s/.*<$1>\\([^<]*\\)<\\/$1>.*/\\1/p" "$2" | head -n 1 | tr -d ' \t\r'
}

now=$(date -u +%Y%m%d.%H%M%S)
last_updated=$(printf '%s' "$now" | tr -d '.')

# Find every published version directory: <group>/<artifact>/<version>/.
find "$out" -mindepth 4 -maxdepth 4 -type d | while read -r vdir; do
  pom=$(find "$vdir" -maxdepth 1 -name '*.pom' | head -n 1)
  [ -n "$pom" ] || continue
  group=$(pom_field groupId "$pom")
  artifact=$(pom_field artifactId "$pom")
  version=$(pom_field version "$pom")
  adir=$(dirname "$vdir")
  [ -n "$group" ] && [ -n "$artifact" ] && [ -n "$version" ] || continue

  # Snapshot-version metadata: one entry per published file, keyed by
  # extension and classifier (empty when the file has none).
  entries=""
  for f in "$vdir"/*; do
    case $f in
      *.md5 | *.sha1 | */maven-metadata.xml) continue ;;
    esac
    base=$(basename "$f")
    # base is <artifact>-<version>[-classifier].<ext>
    stem=${base%.*}
    ext=${base##*.}
    rest=${stem#"$artifact-$version"}
    classifier=""
    case $rest in
      -*) classifier=${rest#-};;
    esac
    entries="$entries
      <snapshotVersion>
        <extension>$ext</extension>"
    [ -n "$classifier" ] && entries="$entries
        <classifier>$classifier</classifier>"
    entries="$entries
        <value>$version</value>
      </snapshotVersion>"
  done

  cat > "$vdir/maven-metadata.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<metadata modelVersion="1.1.0">
  <groupId>$group</groupId>
  <artifactId>$artifact</artifactId>
  <version>$version</version>
  <versioning>
    <snapshot>
      <timestamp>$now</timestamp>
      <buildNumber>1</buildNumber>
    </snapshot>
    <snapshotVersions>$entries
    </snapshotVersions>
    <lastUpdated>$last_updated</lastUpdated>
  </versioning>
</metadata>
EOF

  # Artifact-level metadata: the list of published versions.
  cat > "$adir/maven-metadata.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<metadata modelVersion="1.1.0">
  <groupId>$group</groupId>
  <artifactId>$artifact</artifactId>
  <versioning>
    <latest>$version</latest>
    <release>$version</release>
    <versions>
      <version>$version</version>
    </versions>
    <lastUpdated>$last_updated</lastUpdated>
  </versioning>
</metadata>
EOF
done

# Checksums last, over everything the publish and the metadata wrote,
# except the checksum files themselves.
checksum_all $(find "$out" -type f \( -name '*.jar' -o -name '*.pom' -o -name 'maven-metadata.xml' \) | sort)

# Group, version and artifact ids for the consumption snippets, read from
# published POMs rather than hardcoded here. The umbrella artifact is the
# one named scarlet_<binary version>; parquet is scarlet-parquet_<...>.
sample_pom=$(find "$out" -name '*.pom' | sort | head -n 1)
group=$(pom_field groupId "$sample_pom")
version=$(pom_field version "$sample_pom")
umbrella=$(find "$out" -name 'scarlet_*.pom' | sort | head -n 1)
umbrella_id=$(pom_field artifactId "$umbrella")
parquet=$(find "$out" -name 'scarlet-parquet_*.pom' | sort | head -n 1)
parquet_id=$(pom_field artifactId "$parquet")
# The sbt %% names drop the _<binary version> suffix.
umbrella_sbt=${umbrella_id%_*}
parquet_sbt=${parquet_id%_*}

# --- How to consume the folder -------------------------------------------
# The folder is a Maven repository on disk. Point each tool at it and
# nothing else for Scarlet; a stale ~/.ivy2/local or ~/.m2 can silently
# win, so resolve Scarlet only from this folder.
echo
echo "Local Maven repository written to $out"
echo
echo "Maven (pom.xml):"
echo "  <repositories>"
echo "    <repository>"
echo "      <id>scarlet-local</id>"
echo "      <url>file://$out</url>"
echo "    </repository>"
echo "  </repositories>"
echo "  <dependencies>"
echo "    <dependency>"
echo "      <groupId>$group</groupId>"
echo "      <artifactId>$umbrella_id</artifactId>"
echo "      <version>$version</version>"
echo "    </dependency>"
echo "    <dependency>"
echo "      <groupId>$group</groupId>"
echo "      <artifactId>$parquet_id</artifactId>"
echo "      <version>$version</version>"
echo "    </dependency>"
echo "  </dependencies>"
echo
echo "Gradle (build.gradle.kts):"
echo "  repositories { maven { url = uri(\"file://$out\") } }"
echo "  dependencies {"
echo "    implementation(\"$group:$umbrella_id:$version\")"
echo "    implementation(\"$group:$parquet_id:$version\")"
echo "  }"
echo
echo "sbt (build.sbt):"
echo "  ThisBuild / resolvers += \"scarlet-local\" at \"file://$out\""
echo "  libraryDependencies ++= Seq("
echo "    \"$group\" %% \"$umbrella_sbt\" % \"$version\","
echo "    \"$group\" %% \"$parquet_sbt\" % \"$version\","
echo "  )"
echo
echo "Parquet is optional and not part of the umbrella artifact, so"
echo "declare scarlet-parquet alongside scarlet in every consumer."
echo "Resolve Scarlet only from this folder; a stale ~/.ivy2/local or"
echo "~/.m2 can silently win over a fresh one."
