# Kubernetes lab

Runs the API (`cdr-api`, two replicas) on a one-node k3s cluster inside Docker. ClickHouse stays in the demo stack;
the pods reach it through the shared Docker network. `deploy.sh` also tests the result and saves the evidence.

```bash
bash kubernetes/deploy.sh standard        # or dev; the demo stack of that profile must be running
curl -s http://127.0.0.1:30080/health
docker exec cdr-kubernetes-k3s-1 kubectl -n cdr get pods
docker exec cdr-kubernetes-k3s-1 kubectl -n cdr logs -l app=cdr-api --tail 20
```

- `api.yaml`: Deployment (probes, limits, non-root, read-only filesystem) and NodePort Service.
- `compose.yaml`: the k3s node. Only `127.0.0.1:30080` is published.
- The database password goes from `output-sink/demo/.env.demo` to a Secret and is never in Git.
- If ClickHouse is recreated its address can change: run `deploy.sh` again.

Evidence in `reports/evidence/<time>-kubernetes/`: `results.tsv`, `status.txt`, `describe-pods.txt`, `events.txt`, `pod-logs.txt`.
