#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEFAULT_ALLOY_VERSION="6.2.0"
DEFAULT_ALLOY_SHA256="6037cbeee0e8423c1c468447ed10f5fcf2f2743a2ffc39cb1c81f2905c0fdb9d"
ALLOY_VERSION="${ALLOY_VERSION:-$DEFAULT_ALLOY_VERSION}"
ALLOY_OUTPUT_DIR="${ALLOY_OUTPUT_DIR:-$ROOT/tmp/alloy-output}"
ALLOY_JAR="${ALLOY_JAR:-$ROOT/tmp/alloy/org.alloytools.alloy.dist-$ALLOY_VERSION.jar}"
ALLOY_URL="${ALLOY_URL:-https://repo1.maven.org/maven2/org/alloytools/org.alloytools.alloy.dist/$ALLOY_VERSION/org.alloytools.alloy.dist-$ALLOY_VERSION.jar}"
ALLOY_SHA256="${ALLOY_SHA256:-}"
ALLOY_SOLVER="${ALLOY_SOLVER:-glucose}"
ALLOY_OUTPUT_TYPE="${ALLOY_OUTPUT_TYPE:-none}"
ALLOY_COMMAND="${ALLOY_COMMAND:-}"
ALLOY_JOBS="${ALLOY_JOBS:-2}"

if [[ ! "$ALLOY_JOBS" =~ ^[1-9][0-9]*$ ]]; then
  echo "Invalid ALLOY_JOBS: expected a positive integer, got '$ALLOY_JOBS'" >&2
  exit 1
fi

if [[ -z "$ALLOY_SHA256" && "$ALLOY_VERSION" == "$DEFAULT_ALLOY_VERSION" ]]; then
  ALLOY_SHA256="$DEFAULT_ALLOY_SHA256"
fi

checksum_command=()
if command -v sha256sum >/dev/null 2>&1; then
  checksum_command=(sha256sum)
elif command -v shasum >/dev/null 2>&1; then
  checksum_command=(shasum -a 256)
else
  echo "Missing SHA-256 checksum tool: install sha256sum or shasum" >&2
  exit 1
fi

checksum_for() {
  "${checksum_command[@]}" "$1" | awk '{print tolower($1)}'
}

verify_alloy_jar() {
  local jar="$1"

  if [[ -z "$ALLOY_SHA256" ]]; then
    echo "Missing ALLOY_SHA256 for Alloy $ALLOY_VERSION; refusing to use unverified $jar" >&2
    exit 1
  fi

  if [[ ! "$ALLOY_SHA256" =~ ^[0-9A-Fa-f]{64}$ ]]; then
    echo "Invalid ALLOY_SHA256 for Alloy $ALLOY_VERSION: expected 64 hex characters" >&2
    exit 1
  fi

  local expected
  expected="$(printf '%s' "$ALLOY_SHA256" | tr '[:upper:]' '[:lower:]')"
  local actual
  actual="$(checksum_for "$jar")"
  if [[ "$actual" != "$expected" ]]; then
    echo "Alloy jar checksum mismatch for $jar" >&2
    echo "  expected: $expected" >&2
    echo "  actual:   $actual" >&2
    return 1
  fi
}

cd "$ROOT"

models=()
while IFS= read -r -d '' file; do
  models+=("$file")
done < <(find formal -name '*.als' -print0 | sort -z)

if [[ ${#models[@]} -eq 0 ]]; then
  echo "No Alloy models found under formal/" >&2
  exit 1
fi

mkdir -p "$ALLOY_OUTPUT_DIR"

if command -v alloy6 >/dev/null 2>&1; then
  alloy=(alloy6)
else
  if [[ ! -f "$ALLOY_JAR" ]]; then
    mkdir -p "$(dirname "$ALLOY_JAR")"
    tmp_jar="$(mktemp "$(dirname "$ALLOY_JAR")/.alloy-download.XXXXXX")"
    trap 'rm -f "$tmp_jar"' EXIT
    curl --fail --location --show-error --silent "$ALLOY_URL" --output "$tmp_jar"
    verify_alloy_jar "$tmp_jar"
    mv "$tmp_jar" "$ALLOY_JAR"
    trap - EXIT
  else
    verify_alloy_jar "$ALLOY_JAR" || {
      rm -f "$ALLOY_JAR"
      echo "Removed cached Alloy jar with invalid checksum; rerun to download a verified copy" >&2
      exit 1
    }
  fi

  if command -v java >/dev/null 2>&1 && java -version >/dev/null 2>&1; then
    alloy=(java -jar "$ALLOY_JAR")
  elif command -v mise >/dev/null 2>&1; then
    alloy=(mise exec -- java -jar "$ALLOY_JAR")
  else
    echo "Missing Alloy runtime: install alloy6 or provide java for $ALLOY_JAR" >&2
    exit 1
  fi
fi

alloy_commands_for() {
  awk '/^(run|check)[[:space:]]+[[:alpha:]_][[:alnum:]_]*/ { print $2 }' "$1"
}

safe_path_component() {
  printf "%s" "$1" | tr -c '[:alnum:]_.-' '_'
}

verify_receipt() {
  local receipt="$1"
  local model="$2"
  local command="$3"

  if [[ ! -f "$receipt" ]]; then
    echo "Missing Alloy receipt for $command in $model" >&2
    return 1
  fi

  if grep -q '"expects":-1' "$receipt"; then
    echo "All Alloy commands in $model must declare an expect result" >&2
    echo "Command missing expect result: $command" >&2
    return 1
  fi
}

run_alloy_command() {
  local model="$1"
  local command="$2"
  local output_dir="$3"

  mkdir -p "$output_dir"
  echo "  $command"
  "${alloy[@]}" exec -f -s "$ALLOY_SOLVER" -t "$ALLOY_OUTPUT_TYPE" -c "$command" -o "$output_dir" "$model"
  verify_receipt "$output_dir/receipt.json" "$model" "$command"
}

wait_for_alloy_slot() {
  local failure_ref="$1"

  while [[ "$(jobs -pr | wc -l | tr -d ' ')" -ge "$ALLOY_JOBS" ]]; do
    if ! wait -n; then
      printf -v "$failure_ref" "%s" "1"
    fi
  done
}

wait_for_alloy_jobs() {
  local failure_ref="$1"

  while [[ "$(jobs -pr | wc -l | tr -d ' ')" -gt 0 ]]; do
    if ! wait -n; then
      printf -v "$failure_ref" "%s" "1"
    fi
  done
}

run_alloy_commands_for_model() {
  local model="$1"
  local model_output
  local command
  local safe_model
  local safe_command
  local index=0
  local failed=0
  local commands=()

  mapfile -t commands < <(alloy_commands_for "$model")
  if [[ ${#commands[@]} -eq 0 ]]; then
    echo "No Alloy commands found in $model" >&2
    return 1
  fi

  safe_model="$(safe_path_component "$model")"
  model_output="$ALLOY_OUTPUT_DIR/$safe_model"
  rm -rf "$model_output"
  mkdir -p "$model_output"

  echo "Verifying $model (${#commands[@]} commands, $ALLOY_JOBS parallel jobs)"
  for command in "${commands[@]}"; do
    wait_for_alloy_slot failed
    index=$((index + 1))
    safe_command="$(safe_path_component "$command")"
    run_alloy_command "$model" "$command" "$model_output/$index-$safe_command" &
  done

  wait_for_alloy_jobs failed
  [[ "$failed" -eq 0 ]]
}

for model in "${models[@]}"; do
  if [[ -n "$ALLOY_COMMAND" ]]; then
    echo "Verifying $model"
    "${alloy[@]}" exec -f -s "$ALLOY_SOLVER" -t "$ALLOY_OUTPUT_TYPE" -c "$ALLOY_COMMAND" -o "$ALLOY_OUTPUT_DIR" "$model"
    verify_receipt "$ALLOY_OUTPUT_DIR/receipt.json" "$model" "$ALLOY_COMMAND"
    continue
  fi

  run_alloy_commands_for_model "$model"
done
