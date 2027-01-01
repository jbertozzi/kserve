#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
ns=kserve-lab-models
case ${1:-opt} in
  opt) workload=opt125m-pp3; model=facebook/opt-125m; api=completions ;;
  qwen) workload=qwen25-05b-pp3; model=Qwen/Qwen2.5-0.5B-Instruct; api=chat/completions ;;
  *) printf 'Usage: %s [opt|qwen]\n' "$0" >&2; exit 2 ;;
esac
lws=$workload-kserve-mn
leader=$lws-0
svc=$workload-kserve-workload-svc
k=(kubectl --context kserve-lab --namespace "$ns")
[[ $("${k[@]}" config view --minify -o jsonpath='{.clusters[0].cluster.server}') == https://127.0.0.1:16444 ]]
work=$(mktemp -d)
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; rm -rf "$work"' EXIT

"${k[@]}" wait --for=condition=Ready llminferenceservice/"$workload" --timeout=420s
"${k[@]}" wait --for=condition=Available leaderworkerset/"$lws" --timeout=30s
"${k[@]}" get leaderworkerset "$lws" -o json | jq -e 'select(.spec.replicas == 1 and .spec.leaderWorkerTemplate.size == 3 and .status.readyReplicas == 1) | {replicas:.spec.replicas, size:.spec.leaderWorkerTemplate.size, readyGroups:.status.readyReplicas}'
selector="leaderworkerset.sigs.k8s.io/name=$lws"
"${k[@]}" get pod -l "$selector" -o json | jq -e '
  .items | select(length == 3 and ([.[].spec.nodeName] | unique | length) == 3) |
  select(all(.[]; . as $pod |
    all(.spec.volumes[]; .persistentVolumeClaim == null) and
    any(.status.initContainerStatuses[]; .name == "storage-initializer" and .state.terminated.exitCode == 0) and
    any(.spec.initContainers[]; .name == "storage-initializer" and (.args[0] | startswith("hf://"))) and
    any(.spec.containers[] | select(.name == "main") | .volumeMounts[];
      .mountPath == "/mnt/models" and (.name as $modelVol | any($pod.spec.volumes[]; .name == $modelVol and .emptyDir != null))))) |
  map({pod:.metadata.name,node:.spec.nodeName, initExitCode:(.status.initContainerStatuses[] | select(.name=="storage-initializer") | .state.terminated.exitCode)})'
"${k[@]}" get endpointslice -l "kubernetes.io/service-name=$svc" -o json | jq -e --arg leader "$leader" '[.items[].endpoints[] | select(.conditions.ready == true) | .targetRef.name] | select(. == [$leader])'
for rank in 0 1 2; do
  pod=$leader
  if [[ $rank != 0 ]]; then pod=$leader-$rank; fi
  echo "=== $pod / storage-initializer ==="
  "${k[@]}" logs "$pod" -c storage-initializer --tail=10
  echo "=== $pod / vLLM ==="
  "${k[@]}" logs "$pod" -c main > "$work/rank-$rank.log"
  grep -E "world_size=3 rank=$rank .*backend=gloo" "$work/rank-$rank.log"
  grep -E 'node_rank=|rank .*PP rank|KV cache|Model loading' "$work/rank-$rank.log" || true
done

# Ask kubectl to allocate a free loopback port and forward only the workload Service.
"${k[@]}" port-forward --address 127.0.0.1 "service/$svc" :8000 > "$work/forward" 2>&1 &
pid=$!
for ((i=0;i<30;i++)); do
  port=$(awk '/^Forwarding from 127\.0\.0\.1:/ {split($3,a,":"); print a[2]; exit}' "$work/forward")
  [[ -z $port ]] || break
  if ! kill -0 "$pid" 2>/dev/null; then grep . "$work/forward" >&2; exit 1; fi
  sleep 1
done
: "${port:?port-forward not ready}"
base="http://127.0.0.1:$port"
[[ $(curl -fsS --max-time 10 -o /dev/null -w '%{http_code}' "$base/health") == 200 ]]
echo '/health HTTP 200'
curl -fsS --max-time 10 "$base/v1/models" | jq -e --arg model "$model" 'select(any(.data[]; .id == $model))'
if [[ $api == chat/completions ]]; then
  req=$(jq -nc --arg model "$model" '{model:$model,messages:[{role:"user",content:"Answer with one word: What is the capital of France?"}],max_tokens:32,temperature:0}')
else
  req=$(jq -nc --arg model "$model" '{model:$model,prompt:"The capital of France is",max_tokens:16,temperature:0,ignore_eos:true}')
fi
curl -fsS --max-time 90 -H 'Content-Type: application/json' --data "$req" "$base/v1/$api" | jq -e 'select(.usage.completion_tokens > 0 and ((.choices[0].message.content // .choices[0].text // "") | length > 0))'
curl -fsS --max-time 10 "$base/metrics" | awk '/^vllm:(generation_tokens_total|prompt_tokens_total)\{/ {print; if ($1 ~ /^vllm:generation_tokens_total/ && $NF+0 > 0) ok=1} END {exit !ok}'
kubectl --context kserve-lab get pvc -A -o json | jq -e '.items | length == 0'
