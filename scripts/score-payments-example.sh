#!/bin/sh
# Runs the Java user-function Parquet example with one command from the repository root.
set -eu
cd "$(dirname "$0")/.."
exec sbt -batch "scarlet-tests/Test/runMain externaluser.ScorePaymentsExample"
