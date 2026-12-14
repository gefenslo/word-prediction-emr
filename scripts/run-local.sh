#!/usr/bin/env bash
# Runs the pipeline on this computer in Hadoop local mode: no cluster, no AWS cost, no Hadoop
# install needed (the Hadoop libraries come from Maven).
#
# Usage: scripts/run-local.sh example   # Steps 2-3 on the hand-verified example (both styles)
#        scripts/run-local.sh chain     # Steps 1-4 on sample/sample-3gram.txt (both styles)
#
# Output goes to out/local-<mode>/ (ignored by git). Needs Java 8+ and Maven on the PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-}"
if [[ "$mode" != "example" && "$mode" != "chain" ]]; then
  echo "Usage: $0 <example|chain>" >&2
  exit 2
fi

mvn -B -q compile
mvn -B -q dependency:build-classpath -Dmdep.includeScope=compile -Dmdep.outputFile=target/classpath.txt
CP="target/classes:$(cat target/classpath.txt)"
export LC_ALL=C.UTF-8

work="out/local-$mode"
rm -rf "$work"
mkdir -p "$work"

# run <log-name> <args...>: run a step quietly, show its log only if it fails.
run() {
  local log="$work/$1.log"
  shift
  if ! java -cp "$CP" "$@" > "$log" 2>&1; then
    echo "FAILED: $*" >&2
    cat "$log" >&2
    exit 1
  fi
}

check_same() { # <label> <expected-file> <actual-files...>
  local label="$1" expected="$2"
  shift 2
  if diff <(sort "$expected") <(cat "$@" | sort) > /dev/null; then
    echo "  OK   $label"
  else
    echo "  FAIL $label"
    diff <(sort "$expected") <(cat "$@" | sort) || true
    exit 1
  fi
}

if [[ "$mode" == "example" ]]; then
  for style in pairs stripes; do
    for combiner in true false; do
      dir="$work/$style-combiner-$combiner"
      mkdir -p "$dir"
      run "$style-$combiner-step2" "dsp.$style.Step2RTable" "-Duse.combiner=$combiner" \
        "-Duse.inmapper.combining=$combiner" \
        sample/example-step1 "$dir/step2"
      check_same "$style step2 (combiner=$combiner)" sample/example-expected-step2.tsv "$dir"/step2/part-*
      if [[ "$combiner" == "false" ]]; then
        emitted=$(awk -F '\t' '$2 == "MAP_OUTPUT_RECORDS" {print $3}' "$dir/step2/_COUNTERS.tsv")
        if [[ "$emitted" != "12" ]]; then
          echo "FAIL: without local aggregation, six input trigrams must emit 12 contributions (got $emitted)" >&2
          exit 1
        fi
        echo "  OK   $style emits all 12 contributions with local aggregation disabled"
      fi
      # Through ProbabilityStep, so the _N_TOTAL hand-off is tested too.
      run "$style-$combiner-step3" dsp.ProbabilityStep "$style" \
        sample/example-step1 "$dir/step2" "$dir/step3"
      check_same "$style step3 (combiner=$combiner)" sample/example-expected-step3.tsv "$dir"/step3/part-*
      grep -h '^SKIPPED_ZERO_DENOMINATOR=' "$work/$style-$combiner-step3.log" | sed 's/^/       /' || true
    done
  done
  echo "example: all checks passed"
else
  for style in pairs stripes; do
    for combiner in true false; do
      dir="$work/$style-combiner-$combiner"
      mkdir -p "$dir"
      run "$style-$combiner-step1" "dsp.$style.Step1Count" -Dinput.format=text "-Duse.combiner=$combiner" \
        sample/sample-3gram.txt "$dir/step1"
      run "$style-$combiner-step2" "dsp.$style.Step2RTable" "-Duse.combiner=$combiner" \
        "-Duse.inmapper.combining=$combiner" \
        "$dir/step1" "$dir/step2"
      run "$style-$combiner-step3" dsp.ProbabilityStep "$style" "$dir/step1" "$dir/step2" "$dir/step3"
      run "$style-$combiner-step4" dsp.sort.Step4Sort -Dsort.reducers=1 "$dir/step3" "$dir/final"
      echo "  done $style (combiner=$combiner): $(cat "$dir"/final/part-r-* | wc -l | tr -d ' ') output lines"
    done
  done
  reference="$work/pairs-combiner-true/final"
  for other in pairs-combiner-false stripes-combiner-true stripes-combiner-false; do
    if cmp -s <(cat "$reference"/part-r-*) <(cat "$work/$other/final"/part-r-*); then
      echo "  OK   final output of $other is identical to pairs-combiner-true"
    else
      echo "  FAIL final output of $other differs from pairs-combiner-true"
      exit 1
    fi
  done
  echo "chain: all four final outputs are identical. First lines:"
  head -8 "$reference"/part-r-00000
fi
