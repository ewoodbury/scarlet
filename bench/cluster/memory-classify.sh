#!/bin/sh
# Turn one engine exit into an outcome word.
#   memory-classify.sh <exit-code> <logfile> <oom-kill-delta>
# The words are the assignment's: ok, wrong rows, refused, out of memory,
# killed, unsupported, error, timeout.
set -eu

code=${1:?exit code}
log=${2:?logfile}
oom=${3:-0}
case $code in
  ''|*[!0-9-]*) echo "memory-classify: bad exit" >&2; exit 1 ;;
esac
case $oom in
  ''|*[!0-9]*) echo "memory-classify: bad oom delta" >&2; exit 1 ;;
esac

text=""
if [ -f "$log" ]; then
  text=$(cat "$log")
fi

has() {
  printf '%s' "$text" | grep -q "$1"
}

# The timer fired. That is a timeout even when the log also has an error.
if [ "$code" -eq 124 ]; then
  echo timeout
  exit 0
fi

# The JVM named OutOfMemoryError. A following SIGKILL does not turn it into
# a kernel kill: the engine ran out of its heap.
if has 'OutOfMemoryError'; then
  echo "out of memory"
  exit 0
fi

# Signal 9, or the cgroup's oom_kill counter moved, and the JVM did not
# report its own heap error.
if [ "$code" -eq 137 ] || [ "$code" -eq 9 ] || [ "$oom" -gt 0 ]; then
  echo killed
  exit 0
fi

# A line the engine printed on purpose. The first one wins.
marked=$(printf '%s\n' "$text" | awk '
  /^OUTCOME / {
    word = substr($0, 9)
    if (word == "ok" || word == "wrong rows" || word == "refused" ||
        word == "out of memory" || word == "killed" || word == "unsupported" ||
        word == "error" || word == "timeout") {
      print word
      exit
    }
  }
')
if [ -n "$marked" ]; then
  printf '%s\n' "$marked"
  exit 0
fi

# DuckDB's own message. It is not the JVM class name, so it stays a refusal:
# the process exited, the kernel did not kill it.
if has 'Out of Memory'; then
  echo refused
  exit 0
fi

if [ "$code" -eq 0 ]; then
  echo ok
  exit 0
fi

echo error
