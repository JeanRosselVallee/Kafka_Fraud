#!/usr/bin/env bash
# push_image.sh — Tag and push the local consumer image to Artifact Registry.
# Usage: bash push_image.sh <PROJECT_ID> <REGION> <REPO_NAME> [TAG]
# Cf. https://console.cloud.google.com/artifacts/docker/blent-kafka/europe-west1/blent-kafka-repo/consumer_docker_image
# ./docker/3_push_image.sh blent-kafka europe-west1 blent-kafka-repo v2

# 500 Mb free tier. Before pushing a new version tag, delete old tags:
#   gcloud artifacts docker images delete ...:v0 --delete-tags.

set -euo pipefail

PROJECT_ID="${1:?Usage: bash push_image.sh PROJECT_ID REGION REPO_NAME [VERSION_TAG]}"
REGION="${2:-europe-west1}"
REPO="${3:-blent-kafka-repo}"
TAG="${4:-v1}"

LOCAL_IMAGE="consumer_docker_image:local"
REMOTE_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/consumer_docker_image:${TAG}"

echo "==> [1/3] Verifying local image '$LOCAL_IMAGE' exists"
if ! docker image inspect "$LOCAL_IMAGE" &>/dev/null; then
  echo "ERROR: local image '$LOCAL_IMAGE' not found. Run docker build first." >&2
  exit 1
fi

echo "==> [2/3] Tagging '$LOCAL_IMAGE' as '$REMOTE_IMAGE'"
docker tag "$LOCAL_IMAGE" "$REMOTE_IMAGE"

echo "==> [3/3] Pushing '$REMOTE_IMAGE'"
docker push "$REMOTE_IMAGE"

echo "✅ Push complete."
echo "   Image: $REMOTE_IMAGE"