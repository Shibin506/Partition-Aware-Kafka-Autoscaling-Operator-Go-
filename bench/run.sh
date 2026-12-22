#!/usr/bin/env bash
# Runs one benchmark: bench/run.sh <operator|keda|keda-fast|fixed> [minutes]
# Writes bench/results/<policy>.csv (one row per second) and a log of what
# the autoscaler did. Run bench/setup.sh first.
set -euo pipefail
cd "$(dirname "$0")/.."

POLICY=${1:?policy: operator, keda, keda-fast or fixed}
export POLICY
export DURATION_MIN=${2:-${DURATION_MIN:-20}}
# Keep recording for 3 minutes after the load stops, to see the drain and
# the scale-down.
export RECORD_SECONDS=$(( DURATION_MIN * 60 + 180 ))
export REPLICAS=1
[ "$POLICY" = fixed ] && REPLICAS=12
OUT=bench/results
mkdir -p "$OUT"

echo "== $POLICY: ${DURATION_MIN} min load, recording ${RECORD_SECONDS}s"
# Each stage has its own template; names include the policy, so runs never
# share a topic or a consumer group.
render() { envsubst '${POLICY} ${REPLICAS} ${DURATION_MIN} ${RECORD_SECONDS}' < "bench/manifests/$1.yaml.tmpl"; }

# Topic first, then the consumers and the policy, then the recorder, then load.
render topic | kubectl apply -f -
kubectl -n kafka wait "kafkatopic/orders-$POLICY" --for=condition=Ready --timeout=120s
render consumer | kubectl apply -f -
kubectl -n bench rollout status "deploy/workers-$POLICY" --timeout=180s
case "$POLICY" in
  operator)  kubectl apply -f bench/manifests/policy-operator.yaml ;;
  keda)      kubectl apply -f bench/manifests/policy-keda.yaml ;;
  keda-fast) kubectl apply -f bench/manifests/policy-keda-fast.yaml ;;
  fixed)     ;;
  *) echo "unknown policy $POLICY" >&2; exit 2 ;;
esac
render recorder | kubectl apply -f -
kubectl -n bench wait --for=condition=Ready pod -l "job-name=recorder-$POLICY" --timeout=120s
sleep 20 # a quiet baseline before the load
render k6 | kubectl apply -f -

fail() {
  echo "$1; state of the bench namespace:"
  kubectl -n bench get pods -o wide || true
  kubectl -n bench describe job "k6-$POLICY" | tail -20 || true
  kubectl -n bench describe pods -l "job-name=k6-$POLICY" | tail -30 || true
  kubectl -n bench logs "job/k6-$POLICY" --tail=60 || true
  kubectl describe nodes | sed -n '/Allocated resources/,/Events/p' || true
  # Clean up anyway, so the next policy still gets a run.
  kubectl -n bench delete deploy "workers-$POLICY" --wait=true || true
  kubectl -n bench delete job "k6-$POLICY" "recorder-$POLICY" || true
  kubectl -n kafka delete kafkatopic "orders-$POLICY" || true
  case "$POLICY" in
    operator|keda|keda-fast) kubectl delete -f "bench/manifests/policy-$POLICY.yaml" || true ;;
  esac
  exit 1
}

# Fail in minutes, not after the whole timeout, if the load pod can't start.
for _ in $(seq 30); do
  kubectl -n bench get pods -l "job-name=k6-$POLICY" -o name | grep -q . && break
  sleep 2
done
kubectl -n bench wait --for=condition=PodScheduled pod -l "job-name=k6-$POLICY" --timeout=120s \
  || fail "k6 was not scheduled"
kubectl -n bench wait "job/k6-$POLICY" --for=condition=Complete --timeout=$(( DURATION_MIN * 60 + 600 ))s \
  || fail "k6 did not finish"
kubectl -n bench logs "job/k6-$POLICY" > "$OUT/$POLICY.k6.txt"
kubectl -n bench wait "job/recorder-$POLICY" --for=condition=Complete --timeout=600s
# stdout is CSV; anything else in the log is a warning from stderr.
kubectl -n bench logs "job/recorder-$POLICY" | grep -E '^(t,|[0-9])' > "$OUT/$POLICY.csv"
{
  echo "# events"
  kubectl -n bench get events --sort-by=.lastTimestamp | grep -iE "scal|rescale" || true
  if [ "$POLICY" = operator ]; then
    echo "# status"; kubectl -n bench get consumerautoscaler workers-operator -o jsonpath='{.status}' 
  fi
} > "$OUT/$POLICY.log.txt"

# Clean up so the next run has the cluster to itself.
case "$POLICY" in
  operator)  kubectl delete -f bench/manifests/policy-operator.yaml ;;
  keda)      kubectl delete -f bench/manifests/policy-keda.yaml ;;
  keda-fast) kubectl delete -f bench/manifests/policy-keda-fast.yaml ;;
esac
kubectl -n bench delete deploy "workers-$POLICY" "--wait=true"
kubectl -n bench delete job "k6-$POLICY" "recorder-$POLICY"
kubectl -n kafka delete kafkatopic "orders-$POLICY"
echo "== $POLICY done: $OUT/$POLICY.csv ($(wc -l < "$OUT/$POLICY.csv") rows)"
