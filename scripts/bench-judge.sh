#!/usr/bin/env bash
# Usage: scripts/bench-judge.sh DIR
#
# Compares DIR/base.txt with DIR/head.txt (raw benchmark results, one line
# per round) and judges the difference. Writes report.txt and report.csv to
# DIR, then lists every statistically significant (p < 0.05) slowdown or
# growth, whatever its size, on stdout and in the GitHub step summary: each
# needs the user's yes before a merge (bench/README.md "When to run").
#
# Exits 1 when one exceeds its limit (or grows from zero), 2 when nothing
# could be judged:
#
#   sec/op                       > BENCH_TIME_PCT (default 5)
#   cpu_s                        > BENCH_CPU_PCT  (default 3)
#   B/op, allocs/op, disk_B      > BENCH_MEM_PCT  (default 5)
#   peak_heap_B (sampled, noisy),
#   retained_heap_B, gc_scan_heap_B > BENCH_HEAP_PCT (default 15)
set -euo pipefail

die() {
	echo "bench-judge: $*" >&2
	exit 2
}

[[ $# -eq 1 && -f $1/base.txt && -f $1/head.txt ]] || die "usage: scripts/bench-judge.sh DIR (with base.txt and head.txt)"
dir=$1

benchstat=(go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261009192801-be2c69fb417e)
(cd "$dir" && "${benchstat[@]}" base=base.txt head=head.txt) | tee "$dir/report.txt" || die "benchstat failed"
(cd "$dir" && "${benchstat[@]}" -format csv base=base.txt head=head.txt 2>/dev/null) >"$dir/report.csv" ||
	die "benchstat -format csv failed"

# Walk the CSV: a `,<unit>,CI,...` line starts a metric section; data rows
# carry `<name>,<base>,<ci>,<head>,<ci>,<delta%|~|?>,p=<p> n=<n>`, where ~ is
# not significant and ? is a change from zero, which has no percentage.
status=0
awk -F, \
	-v time="${BENCH_TIME_PCT:-5}" -v cpu="${BENCH_CPU_PCT:-3}" \
	-v mem="${BENCH_MEM_PCT:-5}" -v heap="${BENCH_HEAP_PCT:-15}" '
	function human(v) {
		if (unit == "sec/op" && v < 1e-6) return sprintf("%.4g ns", v * 1e9)
		if (unit == "sec/op" && v < 1e-3) return sprintf("%.4g us", v * 1e6)
		if (unit == "sec/op" && v < 1) return sprintf("%.4g ms", v * 1e3)
		if (unit == "sec/op" || unit == "cpu_s") return sprintf("%.4g s", v)
		if (unit == "allocs/op") return sprintf("%d", v)
		if (v >= 1048576) return sprintf("%.4g MiB", v / 1048576)
		if (v >= 1024) return sprintf("%.4g KiB", v / 1024)
		return sprintf("%d B", v)
	}
	BEGIN {
		limit["sec/op"] = time
		limit["cpu_s"] = cpu
		limit["B/op"] = limit["allocs/op"] = limit["disk_B"] = mem
		limit["peak_heap_B"] = limit["retained_heap_B"] = limit["gc_scan_heap_B"] = heap
	}
	$1 == "" && $3 == "CI" { unit = $2; next }
	$1 == "" || $1 == "geomean" || !(unit in limit) || $7 !~ /^p=/ { next }
	{
		judged++
		split($7, pv, /[= ]/)
		if ($6 == "~" || pv[2] + 0 >= 0.05 || $4 + 0 <= $2 + 0) next
		delta = $6; sub(/%$/, "", delta)
		over = $6 == "?" || delta + 0 > limit[unit] + 0
		bad = bad || over
		n++
		printf "  %-11s %s: %s -> %s (%s, p=%s)%s\n", unit, $1, human($2), human($4),
			$6 == "?" ? "from zero" : $6, pv[2], over ? " OVER THE " limit[unit] "% LIMIT" : ""
	}
	END { exit !judged ? 2 : bad ? 1 : n ? 3 : 0 }
' "$dir/report.csv" >"$dir/slower.txt" || status=$?

case $status in
	0) verdict="No significant slowdown or growth." ;;
	1 | 3)
		n=$(wc -l <"$dir/slower.txt")
		verdict="NEEDS THE USER'S YES before merging: $n significant slowdown(s) or growth (p < 0.05), whatever the size."
		[[ -z ${GITHUB_ACTIONS:-} ]] || echo "::warning title=Needs the user's yes::$n significant slowdown(s) or growth; see the end of the log or the run summary."
		;;
	*) die "no judged metric in $dir/report.csv" ;;
esac
echo
echo "$verdict"
cat "$dir/slower.txt"
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
	{
		printf '\n**%s**\n' "$verdict"
		[[ ! -s $dir/slower.txt ]] || printf '\n```\n%s\n```\n' "$(cat "$dir/slower.txt")"
	} >>"$GITHUB_STEP_SUMMARY"
fi
[[ $status -ne 1 ]] || exit 1
