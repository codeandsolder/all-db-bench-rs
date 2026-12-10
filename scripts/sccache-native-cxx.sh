#!/usr/bin/env bash
set -euo pipefail
# Use the centrally managed client; never start a repository-owned daemon.
exec sccache /usr/bin/c++ "$@"
