#!/bin/sh
# Queue one Scarlet measurement on sjc-gpu-01. kubectl on the laptop is not
# used: that kubeconfig's client certificate has expired. The host drainer
# creates the Job when the single bench slot is free.
# Usage: submit.sh <base-sha> <head-sha> [part] [query] [mode]
set -eu
cd "$(dirname "$0")"
HOST="${BENCH_SSH:-ethanw@sjc-gpu-01}"
exec ssh -o BatchMode=yes "$HOST" /home/ethanw/scarlet-bench/bin/enqueue.sh "$@"
