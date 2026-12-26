#!/usr/bin/env bash
# Usage: scripts/bench-ab.sh [-n rounds] -s suite BASE_REF
#
# A/B benchmark gate for performance changes. Builds the test binaries
# for BASE_REF (in a temporary worktree) and for the current working tree
# ("head"), then takes the suite's entries one by one and runs each ROUNDS
# times a side, alternating which side goes first each round so machine
# drift lands on both sides equally. scripts/bench-judge.sh then compares the two, lists every
# significant slowdown, and makes the script exit 1 when one exceeds its
# limit.
#
# It exits 2 when it cannot compare: bad usage, a build or benchmark
# failure, a suite entry with no results on a side, or no S3 server.
#
# Suite lines (bench/suite/*.txt): `<tags> <package> <bench regex> <benchtime>`,
# tags `-` for none. Entries tagged `integration` need a local S3 server;
# when AWS_ENDPOINT_URL_S3 is unset the script starts one in Docker.
# Each side runs with S3INV_FIXTURE_TAG set (head, or the base commit), so
# seeded S3 fixtures are never shared between the sides. On the script's own
# server, whose storage is memory, an entry's fixtures are deleted once its
# rounds are done: the scale suite's don't fit together.
# BASE_GOTOOLCHAIN / HEAD_GOTOOLCHAIN (e.g. go1.26.10) build that side
# with a given Go toolchain, to gate a toolchain upgrade; by default both
# sides use the toolchain `go` resolves for their go.mod.
# BENCH_COOLDOWN (seconds, default 0) sleeps before every run, so a
# laptop's power or thermal limits can't settle on one side; use it when
# sec/op moves with no matching change in B/op or allocs/op.
# Results land in bench/ab/<timestamp>/ (gitignored); each side's full
# benchmark output is in <side>.log.
set -euo pipefail

die() {
	echo "bench-ab: $*" >&2
	exit 2
}

usage() {
	sed -n '2,/^set -e/{s/^# \{0,1\}//p}' "$0" >&2
	exit 2
}

rounds=8
suite=
while getopts "n:s:" opt; do
	case $opt in
		n) rounds=$OPTARG ;;
		s) suite=$OPTARG ;;
		*) usage ;;
	esac
done
shift $((OPTIND - 1))
[[ $# -eq 1 && -n $suite ]] || usage
base_ref=$1
cooldown=${BENCH_COOLDOWN:-0}
[[ $cooldown =~ ^[0-9]+$ ]] || die "BENCH_COOLDOWN must be whole seconds, got '$cooldown'"

root=$(git rev-parse --show-toplevel)
cd "$root"
base_sha=$(git rev-parse --verify "$base_ref^{commit}")
out="bench/ab/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$out/bin"
work=$(mktemp -d)
s3_container=""
cleanup() {
	git worktree remove --force "$work/base" >/dev/null 2>&1 || true
	rm -rf "$work"
	[[ -n $s3_container ]] && docker rm -f "$s3_container" >/dev/null 2>&1 || true
}
trap cleanup EXIT

git worktree add --detach "$work/base" "$base_sha" >/dev/null
echo "base $base_ref ($base_sha) vs head (working tree $(git rev-parse --short HEAD)); $rounds rounds; results in $out"

mapfile -t entries < <(grep -vE '^\s*(#|$)' "$suite")

if grep -q '^integration' <<<"$(printf '%s\n' "${entries[@]}")" && [[ -z ${AWS_ENDPOINT_URL_S3:-} ]]; then
	image=$(sed -n '/^ *image: versity\/versitygw:/{s/^ *image: //p;q}' infra/docker-compose.yml)
	s3_container="s3inv-bench-$$"
	docker run -d --name "$s3_container" -p 127.0.0.1::9000 --tmpfs /data "$image" \
		--port :9000 --access devaccess --secret devsecret posix /data >/dev/null ||
		die "cannot start S3 server ($image)"
	port=$(docker port "$s3_container" 9000 | head -1 | sed 's/.*://')
	export AWS_ENDPOINT_URL_S3="http://127.0.0.1:$port" AWS_ACCESS_KEY_ID=devaccess AWS_SECRET_ACCESS_KEY=devsecret AWS_REGION=us-east-1
	s3_up=false
	for _ in $(seq 1 30); do
		if [[ $(curl -s -o /dev/null -w '%{http_code}' "$AWS_ENDPOINT_URL_S3/" || true) != 000 ]]; then
			s3_up=true
			break
		fi
		sleep 1
	done
	if ! $s3_up; then
		docker logs --tail 20 "$s3_container" >&2 || true
		die "S3 server at $AWS_ENDPOINT_URL_S3 not up after 30s"
	fi
fi

# Compile once per side and package so build time never lands in a run.
for side in base head; do
	src=$root
	[[ $side == base ]] && src=$work/base
	for e in "${entries[@]}"; do
		read -r tags pkg _ _ <<<"$e"
		bin="$out/bin/$side-$(tr '/.' '__' <<<"$pkg")-$tags.test"
		[[ -x $bin ]] && continue
		tagflag=()
		[[ $tags != - ]] && tagflag=(-tags "$tags")
		toolchain=BASE_GOTOOLCHAIN
		[[ $side == head ]] && toolchain=HEAD_GOTOOLCHAIN
		toolchain=${!toolchain:-}
		(cd "$src" && GOTOOLCHAIN=${toolchain:-${GOTOOLCHAIN:-auto}} go test -c "${tagflag[@]}" -o "$root/$bin" "./$pkg") ||
			die "cannot build $side $pkg"
	done
done

# Every entry must produce results on both sides in every round: an entry
# whose regex matches nothing would otherwise drop out of the comparison
# and the gate would pass without measuring it.
run_side() {
	local side=$1 round=$2 e=$3 src=$root tags pkg re bt status=0 run=$out/run.log errlog=$out/run.stderr
	local tag=head
	if [[ $side == base ]]; then
		src=$work/base
		tag=${base_sha:0:6} # the longest fixture name leaves 6 of 63 characters
	fi
	read -r tags pkg re bt <<<"$e"
	((cooldown > 0)) && sleep "$cooldown"
	# Results go to stdout; logs go to stderr, kept apart so a log
	# line written mid-benchmark cannot split a result line.
	(cd "$src/$pkg" && S3INV_FIXTURE_TAG=$tag "$root/$out/bin/$side-$(tr '/.' '__' <<<"$pkg")-$tags.test" \
		-test.run '^$' -test.bench "$re" -test.benchtime "$bt" -test.count 1 -test.benchmem) \
		>"$run" 2>"$errlog" || status=$?
	cat "$run" "$errlog" >>"$out/$side.log"
	if ((status != 0)); then
		tail -n 30 "$run" "$errlog" >&2
		die "$side round $round: entry '$e' failed (exit $status); full output in $out/$side.log"
	fi
	grep -q '^Benchmark' "$run" ||
		die "$side round $round: entry '$e' produced no benchmark results; does $side contain them?"
	grep -E '^(Benchmark|goos|goarch|pkg|cpu)' "$run" >>"$out/$side.txt"
}

for i in "${!entries[@]}"; do
	e=${entries[i]}
	for r in $(seq 1 "$rounds"); do
		if ((r % 2)); then order=(base head); else order=(head base); fi
		for side in "${order[@]}"; do run_side "$side" "$r" "$e"; done
	done
	if [[ -n $s3_container && $e == integration* ]]; then
		mib=$(docker exec "$s3_container" sh -c 'du -sm /data && rm -rf /data/fixture-*' | cut -f1) ||
			die "cannot delete the fixtures of entry '$e'"
		echo "fixtures of both sides: $mib MiB"
	fi
	echo "$(date -u +%T) entry $((i + 1))/${#entries[@]} done: $e"
done

scripts/bench-judge.sh "$out"
