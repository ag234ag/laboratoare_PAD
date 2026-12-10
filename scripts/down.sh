#!/usr/bin/env bash
# Șterge aplicația și apoi toată infrastructura AWS, în ordinea sigură:
# Load Balancer-ul și volumele EBS (create de Kubernetes) înainte de terraform destroy.
# Utilizare: ./scripts/down.sh [argumente pentru terraform destroy, ex. -auto-approve]
set -euo pipefail
cd "$(dirname "$0")/.."

CONTEXT=pad-eks
NAMESPACE=laborator

REGION=$(terraform -chdir=infra output -raw region 2>/dev/null || echo eu-central-1)
CLUSTER=$(terraform -chdir=infra output -raw cluster_name 2>/dev/null || true)

if [ -n "$CLUSTER" ] && aws eks describe-cluster --region "$REGION" --name "$CLUSTER" >/dev/null 2>&1; then
  echo "==> 1/3 Curățare Kubernetes în clusterul $CLUSTER"
  aws eks update-kubeconfig --region "$REGION" --name "$CLUSTER" --alias "$CONTEXT" >/dev/null
  K="kubectl --context $CONTEXT"

  LB_HOST=$($K get svc gateway -n "$NAMESPACE" -o jsonpath='{.status.loadBalancer.ingress[0].hostname}' 2>/dev/null || true)
  helm uninstall laborator --kube-context "$CONTEXT" -n "$NAMESPACE" --wait 2>/dev/null || true
  # helm uninstall nu șterge PVC-urile StatefulSet-urilor.
  $K delete pvc --all -n "$NAMESPACE" --ignore-not-found --wait=true

  echo "    aștept ștergerea volumelor EBS"
  for _ in $(seq 1 60); do
    [ -z "$($K get pv -o name 2>/dev/null)" ] && break
    sleep 5
  done

  if [ -n "$LB_HOST" ]; then
    echo "    aștept ștergerea Load Balancer-ului $LB_HOST"
    for _ in $(seq 1 60); do
      [ "$(aws elbv2 describe-load-balancers --region "$REGION" \
        --query "length(LoadBalancers[?DNSName=='$LB_HOST'])" --output text)" = "0" ] && break
      sleep 5
    done
  fi
  $K delete namespace "$NAMESPACE" --ignore-not-found
else
  echo "==> 1/3 Clusterul nu există; sar peste curățarea Kubernetes"
fi

echo "==> 2/3 Terraform destroy"
terraform -chdir=infra destroy "$@"

echo "==> 3/3 Verificare resturi (toate trebuie să fie goale)"
echo "Volume EBS neatașate: $(aws ec2 describe-volumes --region "$REGION" --filters Name=status,Values=available --query 'Volumes[].VolumeId' --output text)"
echo "Load Balancere:       $(aws elbv2 describe-load-balancers --region "$REGION" --query 'LoadBalancers[].LoadBalancerName' --output text)"
echo "Clustere EKS:         $(aws eks list-clusters --region "$REGION" --query 'clusters' --output text)"
