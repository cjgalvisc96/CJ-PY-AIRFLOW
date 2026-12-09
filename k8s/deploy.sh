#!/usr/bin/env bash
# Deploy the whole stack to a Kubernetes cluster with Helm.
#   ENV=dev  k8s/deploy.sh   # kind: loads the local image into the cluster
#   ENV=prod k8s/deploy.sh   # real cluster: image pulled from the registry in values-prod.yaml
set -euo pipefail
cd "$(dirname "$0")"

ENV="${ENV:-dev}"
CONTEXT="${KUBE_CONTEXT:-kind-airflow-pipelines}"
IMAGE="${IMAGE:-airflow-pipelines:local}"
AIRFLOW_CHART_VERSION="${AIRFLOW_CHART_VERSION:-1.22.0}"
KUBECTL=(kubectl --context "$CONTEXT")
HELM=(helm --kube-context "$CONTEXT")

if [[ "$ENV" == "dev" ]]; then
  echo "==> Loading images into kind"
  kind load docker-image "$IMAGE" --name airflow-pipelines
fi

echo "==> Platform services (namespace platform)"
"${HELM[@]}" upgrade --install platform charts/pipelines-platform \
  --namespace platform --create-namespace \
  -f charts/pipelines-platform/values.yaml -f "charts/pipelines-platform/values-${ENV}.yaml" \
  --wait --timeout 10m

echo "==> Airflow (namespace airflow, official chart ${AIRFLOW_CHART_VERSION})"
helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
helm repo update apache-airflow >/dev/null
"${HELM[@]}" upgrade --install airflow apache-airflow/airflow --version "$AIRFLOW_CHART_VERSION" \
  --namespace airflow --create-namespace \
  -f values/airflow/values.yaml -f "values/airflow/values-${ENV}.yaml" \
  --wait --timeout 15m

"${KUBECTL[@]}" -n airflow get pods
"${KUBECTL[@]}" -n platform get pods
