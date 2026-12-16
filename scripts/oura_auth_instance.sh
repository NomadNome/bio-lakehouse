#!/bin/bash
# Usage: bash scripts/oura_auth_instance.sh .env.secondary /bio-lakehouse-secondary/oura-oauth
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"
ENV_FILE="${1:?Supply a private instance environment file}"
PARAM="${2:?Supply the SSM parameter path for this instance}"
set -a
source "$ENV_FILE"
set +a
exec "${BIO_VENV:-$HOME/.local/share/bio-lakehouse-venv}/bin/python" \
    "$PROJECT_DIR/scripts/oura_oauth_authorize.py" \
    --client-id "${OURA_CLIENT_ID:?Missing client ID}" \
    --ssm-param "$PARAM"
