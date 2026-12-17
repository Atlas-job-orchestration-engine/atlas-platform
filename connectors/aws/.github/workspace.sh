#!/usr/bin/env bash
# Recreate the parent paths required by the shared Maven reactor from a clean checkout.
set -euo pipefail
target=${1:?Specify an empty build directory}
mkdir -p "$target/connectors/aws"
cp -R build-support/. "$target/"
cp .dockerignore "$target"
git archive HEAD common compose docs infra integration-tests workers pom.xml README.md | tar -x -C "$target/connectors/aws"
