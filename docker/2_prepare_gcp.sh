#!/usr/bin/env bash
# 2_gcp_prepare.sh 
# One-shot per project
# Prepare GCP for consumer deployment (pre-built image).
# Enables APIs, creates the repo, configures Docker auth.

# Usage: bash 2_gcp_prepare.sh <PROJECT_ID> <REGION> <REPO_NAME>
# ./docker/2_prepare_gcp.sh blent-kafka europe-west1 blent-kafka-repo

# The artifact is the Docker image of the app, stored in a
# Google Artifact Registry repository hosted on Google Cloud

set -euo pipefail

PROJECT_ID="${1:?Usage: bash gcp_prepare.sh PROJECT_ID REGION REPO_NAME}"
REGION="${2:-europe-west1}"
REPO="${3:-fraud-repo}"

# Install gcloud CLI
if ! command -v gcloud &>/dev/null; then
  echo "==> gcloud not found, installing via snap..."
  sudo snap install google-cloud-cli --classic
  echo "==> gcloud installed. You may need to restart your shell."
fi

# Login to GCloud account
gcloud auth login

echo "==> [1/3] Setting project to $PROJECT_ID"
gcloud config set project "$PROJECT_ID"

echo "==> [2/3] Enabling required APIs (Artifact Registry + Cloud Run Admin)"
gcloud services enable artifactregistry.googleapis.com run.googleapis.com

echo "==> [3/3] Creating Artifact Registry repository '$REPO' in $REGION"
gcloud artifacts repositories create "$REPO" \
  --repository-format=docker \
  --location="$REGION" \
  --description="Docker images for the Kafka fraud consumer" || true

echo "==> Configuring Docker authentication for $REGION"
gcloud auth configure-docker "${REGION}-docker.pkg.dev"

echo "✅ GCP preparation complete."
echo "   Repository: ${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}"
