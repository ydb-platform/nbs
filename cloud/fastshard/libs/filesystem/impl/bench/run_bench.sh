#!/usr/bin/env bash
#
# Runs a fastshard benchmark binary with the silk crash dumper set up: on a
# crash or on SIGQUIT, gdb attaches to the process and prints the backtraces
# of all the threads and the silk fiber list to stdout.
#
# Usage: run_bench.sh <bench|cpus8|cpus32> [benchmark args...]
#
#   run_bench.sh cpus8 --benchmark_filter=\
#       '^HashTableIndexShardCpus8CreateUnlinkNode/256/process_time/real_time$'
#
# The binary has to be built first:
#
#   ./ya make --build=profile -DFORCE_STATIC_LINKING=yes \
#       --add-result=.cc --add-result=.h --add-result=.cpp \
#       cloud/fastshard/libs/filesystem/impl/bench/<bench|cpus8|cpus32>
#
# Environment:
#   CRASH_DUMPER_GDB - gdb to use, defaults to "ya tool gdb --print-path".
#   SILK_CRASH_DUMPER_SCRIPT_DIR - gdb scripts, default to the source tree.
#   HANG_TIMEOUT - if set (e.g. 60s), sends SIGQUIT after this time: a hung
#       run dumps its state and exits with code 124.
#

set -euo pipefail

BENCH_DIR=$(readlink -e "$(dirname "$0")")
ROOT_DIR=$(readlink -e "$BENCH_DIR/../../../../../..")

TARGET=${1:-}
case "$TARGET" in
    bench)
        BIN="$BENCH_DIR/bench"
        ;;
    cpus8|cpus32)
        BIN="$BENCH_DIR/$TARGET/$TARGET"
        ;;
    *)
        echo "usage: $0 <bench|cpus8|cpus32> [benchmark args...]" >&2
        exit 1
        ;;
esac
shift

if [[ ! -x "$BIN" ]]; then
    echo "$BIN not found, build it first:" >&2
    echo "  ./ya make --build=profile -DFORCE_STATIC_LINKING=yes" \
        "--add-result=.cc --add-result=.h --add-result=.cpp" \
        "cloud/fastshard/libs/filesystem/impl/bench/$TARGET" >&2
    exit 1
fi

if [[ -z "${SILK_CRASH_DUMPER_SCRIPT_DIR:-}" ]]; then
    SILK_CRASH_DUMPER_SCRIPT_DIR=$ROOT_DIR/contrib/libs/silk/src/gdb
fi
export SILK_CRASH_DUMPER_SCRIPT_DIR

if [[ -z "${CRASH_DUMPER_GDB:-}" ]]; then
    CRASH_DUMPER_GDB=$("$ROOT_DIR/ya" tool gdb --print-path | tail -n 1)
fi
export CRASH_DUMPER_GDB

#
# --foreground: otherwise timeout also sends the signal to the whole process
# group, and this second SIGQUIT kills the process with the default action
# while the dump is still in progress.
#

if [[ -n "${HANG_TIMEOUT:-}" ]]; then
    exec timeout --foreground --signal=QUIT "$HANG_TIMEOUT" "$BIN" "$@"
fi

exec "$BIN" "$@"
