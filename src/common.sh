#!/usr/bin/env bash
# Shared environment for the pipeline scripts. Source it, do not execute it.

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT_ROOT

if [ -f "$PROJECT_ROOT/.env" ]; then
  set -a
  # shellcheck source=/dev/null
  source "$PROJECT_ROOT/.env"
  set +a
fi

PYTHON_BIN="${PYTHON_BIN:-$PROJECT_ROOT/venv/bin/python}"
case "$PYTHON_BIN" in
  /*) ;;
  *) PYTHON_BIN="$PROJECT_ROOT/$PYTHON_BIN" ;;
esac
if [ ! -x "$PYTHON_BIN" ]; then
  PYTHON_BIN="$(command -v python3.12 || command -v python3)"
fi

if [ -z "${JAVA_HOME:-}" ] && [ -x "$HOME/.local/share/jdks/temurin-21/bin/java" ]; then
  export JAVA_HOME="$HOME/.local/share/jdks/temurin-21"
fi
if [ -n "${JAVA_HOME:-}" ]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi

export PYTHONPATH="$PROJECT_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
