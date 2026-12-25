#!/usr/bin/env bash
# Tests scripts/bench-judge.sh on made-up results (make test-scripts).
set -euo pipefail
cd "$(dirname "$0")/.."
unset BENCH_TIME_PCT BENCH_CPU_PCT BENCH_MEM_PCT BENCH_HEAP_PCT GITHUB_ACTIONS
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failed=0

# results FILE UNIT VALUE...: one benchmark line per round. Another metric
# that never changes sits beside UNIT.
results() {
	local file=$1 unit=$2 v
	shift 2
	echo "pkg: example/p" >"$file"
	for v in "$@"; do echo "BenchmarkX/n=1-4 1 $v $unit 7 chunks" >>"$file"; done
}

# check NAME UNIT "BASE..." "HEAD..." EXIT TEXT: judges the results and
# expects the exit status, and TEXT in both the output and the summary.
check() {
	local name=$1 unit=$2 want=$5 text=$6 dir=$tmp/$1 got=0
	mkdir "$dir"
	# shellcheck disable=SC2086
	results "$dir/base.txt" "$unit" $3
	# shellcheck disable=SC2086
	results "$dir/head.txt" "$unit" $4
	GITHUB_STEP_SUMMARY=$dir/summary scripts/bench-judge.sh "$dir" >"$dir/out" 2>&1 || got=$?
	if [[ $got -ne $want ]] || ! grep -qF -- "$text" "$dir/out" || { [[ $want -ne 2 ]] && ! grep -qF -- "$text" "$dir/summary"; }; then
		echo "FAIL $name: exit $got, want $want with '$text'"
		sed 's/^/    /' "$dir/out"
		failed=1
	else
		echo "ok   $name"
	fi
}

base="100 100.1 100.2 100.3 100.4 100.5"
none="No significant slowdown or growth."
check cpu_just_under cpu_s "$base" "102.8 102.9 103 103.1 103.2 103.3" 0 "cpu_s       X/n=1-4: 100.2 s -> 103 s (+2.79%, p=0.002)"
check cpu_just_over cpu_s "$base" "103.2 103.3 103.4 103.5 103.6 103.7" 1 "(+3.19%, p=0.002) OVER THE 3% LIMIT"
check cpu_not_significant cpu_s "100 104 100 104 100 104" "101 109 99 110 100.5 108" 0 "$none"
check cpu_faster cpu_s "$base" "90 90.1 90.2 90.3 90.4 90.5" 0 "$none"
check time_under ns/op "$base" "104 104.1 104.2 104.3 104.4 104.5" 0 "NEEDS THE USER'S YES before merging: 1 "
check time_over ns/op "$base" "106 106.1 106.2 106.3 106.4 106.5" 1 "OVER THE 5% LIMIT"
check heap_under peak_heap_B "$base" "114 114.1 114.2 114.3 114.4 114.5" 0 "NEEDS THE USER'S YES before merging: 1 "
check heap_over peak_heap_B "$base" "116 116.1 116.2 116.3 116.4 116.5" 1 "OVER THE 15% LIMIT"
check disk_tiny disk_B "1000000 1000000 1000000 1000000" "1000100 1000100 1000100 1000100" 0 "(+0.01%"
check disk_over disk_B "$base" "106 106.1 106.2 106.3 106.4 106.5" 1 "OVER THE 5% LIMIT"
check bytes_over B/op "$base" "106 106.1 106.2 106.3 106.4 106.5" 1 "OVER THE 5% LIMIT"
check allocs_from_zero allocs/op "0 0 0 0" "3 3 3 3" 1 "X/n=1-4: 0 -> 3 (from zero"
check ignored_metric runs "$base" "200 201 202 203 204 205" 2 "no judged metric"
exit "$failed"
