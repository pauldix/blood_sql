#!/bin/sh
# Fetches the pinned DataFusion checkout that the sqllogictest runner reads.
# Usage: scripts/fetch_reference.sh [DIR]   (default: $HOME/blood_sql_ref)
set -eu
rev=f95bc5475ca0a303bccc312fd7937a4c794b6d40
dir=${1:-$HOME/blood_sql_ref}/datafusion
[ -d "$dir/.git" ] || { mkdir -p "$dir"; git -C "$dir" init -q; git -C "$dir" remote add origin https://github.com/apache/datafusion; }
git -C "$dir" fetch -q --depth 1 origin "$rev"
git -C "$dir" checkout -q "$rev"
git -C "$dir" submodule update --init --depth 1
