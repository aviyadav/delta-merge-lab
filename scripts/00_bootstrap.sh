#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
LAB_HOME="$(pwd)"

echo "==> Java check (need 11 or 17)"
if ! command -v java >/dev/null; then
  echo "ERROR: java not found. Install Temurin 17 (e.g. 'brew install --cask temurin@17'"
  echo "       or 'sudo apt install openjdk-17-jdk') and re-run."; exit 1
fi
java -version 2>&1 | head -3

echo "==> Python venv"
python3 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
pip install -q -U pip wheel
pip install -q -r requirements.txt

echo "==> Jars (Delta + S3A)"
mkdir -p jars results/events bin
M2="https://repo1.maven.org/maven2"
get() {
  local url="$1" f="jars/$(basename "$1")"
  if [[ -s "$f" ]]; then echo "    have $(basename "$f")"; else
    echo "    fetch $(basename "$f")"; curl -fsSL --retry 3 -o "$f" "$url"; fi
}
get "$M2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar"
get "$M2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar"
get "$M2/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar"
get "$M2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
get "$M2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"

echo "==> Versions"
python - <<'PY'
import pyspark, boto3, importlib.metadata as md
print("pyspark   ", pyspark.__version__)
print("delta-spark", md.version("delta-spark"))
print("boto3     ", boto3.__version__)
PY

# echo "==> RustFS binary check"
# if command -v rustfs >/dev/null; then rustfs --version || true
# elif [[ -x bin/rustfs ]]; then bin/rustfs --version || true
# else
#   echo "    NOT FOUND. Download the release archive for your OS/arch from"
#   echo "    https://github.com/rustfs/rustfs/releases, extract the 'rustfs' binary to ./bin/"
#   echo "    chmod +x bin/rustfs   then:  bin/rustfs --help"
# fi
echo "==> Bootstrap done. Next: source env.sh"
