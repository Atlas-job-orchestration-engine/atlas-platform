#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$root"
mvn -B -ntp -pl :atlas-aws-integration-tests -am \
  -Datlas.smoke=true -Datlas.native.conformance=true \
  -Datlas.manage.compose="${ATLAS_MANAGE_COMPOSE:-false}" test
