# 5_update_and_deploy.sh — Rebuild, push, and deploy the consumer.

# Exits immediately on any error.
set -euo pipefail

NEW_VERSION_TAG=v2
OLD_VERSION_TAG=v2
PROJECT_ID=blent-kafka
REPOSITORY_ID=${PROJECT_ID}-repo
IMAGE_ID=consumer_docker_image
REGION=europe-west1
IMAGE_URL=${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPOSITORY_ID}/${IMAGE_ID}
WORKER_POOL_ID=consumer-worker-pool-${NEW_VERSION_TAG}

echo "==> [1/3] Deleting existing tag ${OLD_VERSION_TAG} (if present)"
gcloud artifacts docker images delete "${IMAGE_URL}:${OLD_VERSION_TAG}" \
  --delete-tags --quiet || echo "Tag ${OLD_VERSION_TAG} not found, continuing."

echo "==> [2/3] Building local image ${IMAGE_ID}:local"
docker build -f docker/Dockerfile -t ${IMAGE_ID}:local .

echo "==> [3/3] Pushing and deploying"
./docker/3a_push_image.sh ${PROJECT_ID} ${REGION} ${REPOSITORY_ID} ${NEW_VERSION_TAG}

if gcloud run worker-pools describe "${WORKER_POOL_ID}" --region="${REGION}" &>/dev/null
then
    echo "==> Deleting worker pool ${WORKER_POOL_ID}"
    gcloud run worker-pools delete "${WORKER_POOL_ID}" --region="${REGION}" --quiet
fi

./docker/3b_deploy_worker.sh ${PROJECT_ID} ${REGION} ${IMAGE_URL}:${NEW_VERSION_TAG} ${WORKER_POOL_ID}

echo "==> To update the number of instances 0 <-> 1"
echo gcloud run worker-pools update ${WORKER_POOL_ID} --instances=1 --region=${REGION}

echo "==> Cf. logs at https://console.cloud.google.com/run/worker-pools/details/${REGION}/${WORKER_POOL_ID}/observability/logs?project=${PROJECT_ID}"
echo "✅ Done."