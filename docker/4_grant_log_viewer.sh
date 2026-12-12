#!/usr/bin/env bash

# Goal: One-shot per guest user: grant read-only IAM roles to a GMail user on a GCP project.

# Roles granted:
#   - run.viewer       : view Cloud Run services, revisions, etc.
#   - logging.viewer   : view Cloud Logging entries

# ---------------------------------------------------------------------------
# Grant Logging viewer role
# ---------------------------------------------------------------------------
# Usage:
#   ./4_grant_log_viewer.sh <USER_GMAIL>

set -euo pipefail

# ---------------------------------------------------------------------------
# Arguments & validation
# ---------------------------------------------------------------------------
if [[ $# -ne 1 ]]; then
  echo "Usage: $0 <USER_GMAIL>" >&2
  exit 1
fi

USER_GMAIL="$1"
PROJECT_ID="blent-kafka"

echo "Granting viewer roles on project '$PROJECT_ID' to '$USER_GMAIL'..."

# ---------------------------------------------------------------------------
# Grant Cloud Run & Logging viewer role
# ---------------------------------------------------------------------------
for ROLE_i in "run.viewer" "logging.viewer"
    do
        gcloud projects add-iam-policy-binding "$PROJECT_ID" \
        --member="user:${USER_GMAIL}" \
        --role="roles/"${ROLE_i}
    done
  
echo "Done. Roles granted to '$USER_GMAIL' on '$PROJECT_ID'."

gcloud projects get-iam-policy blent-kafka \
    --flatten="bindings[].members" \
    --format="table(bindings.role, bindings.members)" | grep viewer

echo """
N.B.: Run this command to revoke the 2 granted roles.
for ROLE_i in run.viewer logging.viewer
    do
        gcloud projects remove-iam-policy-binding $PROJECT_ID --member=user:${USER_GMAIL} --role=roles/\${ROLE_i}
    done
"""