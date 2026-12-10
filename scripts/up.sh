#!/usr/bin/env bash
# Creează infrastructura AWS și instalează aplicația, de la zero sau peste ce există.
# Utilizare: ./scripts/up.sh [argumente pentru terraform apply, ex. -auto-approve]
set -euo pipefail
cd "$(dirname "$0")/.."

CONTEXT=pad-eks
NAMESPACE=laborator

: "${LAB_API_KEY:?Setează LAB_API_KEY (vezi README, Lab 4)}"
for tool in terraform aws kubectl helm docker; do
  command -v "$tool" >/dev/null || { echo "Lipsește $tool" >&2; exit 1; }
done
docker info >/dev/null 2>&1 || { echo "Docker nu rulează: pornește Docker Desktop" >&2; exit 1; }

echo "==> 1/5 Terraform apply"
terraform -chdir=infra init -input=false >/dev/null
terraform -chdir=infra apply "$@"

REGION=$(terraform -chdir=infra output -raw region)
CLUSTER=$(terraform -chdir=infra output -raw cluster_name)
REGISTRY=$(terraform -chdir=infra output -raw ecr_registry)

echo "==> 2/5 kubeconfig (context $CONTEXT)"
aws eks update-kubeconfig --region "$REGION" --name "$CLUSTER" --alias "$CONTEXT" >/dev/null
kubectl --context "$CONTEXT" get nodes

echo "==> 3/5 Imagini în ECR"
# Tag nou dacă există modificări necomise, altfel nodurile ar păstra imaginea veche (IfNotPresent).
TAG=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- api sync-service || TAG="$TAG-dev$(date +%s)"
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY" >/dev/null
docker buildx build --platform linux/amd64 -t "$REGISTRY/pad-api:$TAG" --push ./api
docker buildx build --platform linux/amd64 -t "$REGISTRY/pad-sync:$TAG" --push ./sync-service

echo "==> 4/5 Helm upgrade --install"
helm upgrade --install laborator ./charts/laborator \
  --kube-context "$CONTEXT" --namespace "$NAMESPACE" --create-namespace \
  -f ./charts/laborator/values-aws.yaml \
  --set-string api.image="$REGISTRY/pad-api:$TAG" \
  --set-string sync.image="$REGISTRY/pad-sync:$TAG" \
  --set-string security.apiKey="$LAB_API_KEY" \
  --wait --timeout 10m

echo "==> 5/5 Așteptare Load Balancer"
HOST=""
for _ in $(seq 1 60); do
  HOST=$(kubectl --context "$CONTEXT" get svc gateway -n "$NAMESPACE" -o jsonpath='{.status.loadBalancer.ingress[0].hostname}')
  [ -n "$HOST" ] && break
  sleep 5
done
[ -n "$HOST" ] || { echo "Load Balancer-ul nu a primit adresă; vezi kubectl describe svc gateway -n $NAMESPACE" >&2; exit 1; }
until curl -sf -m 5 "http://$HOST/healthz" >/dev/null; do sleep 10; done

echo
echo "Aplicația rulează:"
echo "  Gateway: http://$HOST"
echo "  Swagger: http://$HOST/docs/"
echo "  Smoke:   ./scripts/smoke.sh http://$HOST"
