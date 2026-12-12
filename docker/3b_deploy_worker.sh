#!/usr/bin/env bash
# deploy_worker.sh — Deploy the Kafka consumer as a Cloud Run Worker Pool.
# A Worker Pool is a set of worker running instances, pull-based (requests records)
# without HTTP endpoint & load balancer.
# one instance runs & bills until stopped.

# Usage: bash deploy_worker.sh <PROJECT_ID> <REGION> <IMAGE_PATH> [POOL_NAME]
# bash deploy_worker.sh blent-kafka europe-west1 \
#   europe-west1-docker.pkg.dev/blent-kafka/blent-kafka-repo/consumer_docker_image:v0 \
#   consumer-worker-pool

set -euo pipefail

PROJECT_ID="${1:?Usage: bash deploy_worker.sh PROJECT_ID REGION IMAGE_PATH [POOL_NAME]}"
REGION="${2:-europe-west1}"
IMAGE="${3:?IMAGE_PATH required (e.g. europe-west1-docker.pkg.dev/.../consumer:v1)}"
POOL="${4:-consumer-worker}"

echo "==> Deploying Worker Pool '$POOL' from image '$IMAGE'"
gcloud beta run worker-pools deploy "$POOL" \
  --image="$IMAGE" \
  --region="$REGION" \
  --project="$PROJECT_ID"

echo "✅ Deployment command finished."
echo "   ⚠️  COST WARNING: A Worker Pool with 1 instance bills continuously"
echo "   (CPU + RAM per second) until you stop it."
echo "   Free tier: 384,204 vCPU-s and 728,744 GiB-s per month."
echo ""
echo "==> Checking execution status..."
gcloud run worker-pools describe "$POOL" --region="$REGION" --project="$PROJECT_ID" \
  --format="value(status.conditions)"

echo ""
echo "==> To STOP the pool and halt billing, run:"
echo "    gcloud run worker-pools update $POOL --instances=0 --region=$REGION --project=$PROJECT_ID"
echo "Cf. worker pool at: https://console.cloud.google.com/run/worker-pools?project=blent-kafka"
echo "==> To DELETE it entirely:"
echo "    gcloud run worker-pools delete $POOL --region=$REGION --project=$PROJECT_ID"