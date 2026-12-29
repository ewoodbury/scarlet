#!/bin/sh
# Installed on the self-hosted runner, outside the repository.
# A workflow file from a fork or a side branch never gets to run here.
set -eu
case ${GITHUB_REPOSITORY:-} in
  ewoodbury/scarlet) ;;
  *)
    echo "refusing repository ${GITHUB_REPOSITORY:-unset}" >&2
    exit 1
    ;;
esac
case ${GITHUB_EVENT_NAME:-} in
  push|workflow_dispatch) ;;
  *)
    echo "refusing event ${GITHUB_EVENT_NAME:-unset}" >&2
    exit 1
    ;;
esac
case ${GITHUB_REF:-} in
  refs/heads/main) ;;
  *)
    echo "refusing ref ${GITHUB_REF:-unset}" >&2
    exit 1
    ;;
esac
exit 0
