# `dse-coord-k8s` — Kubernetes Lease Leader-Memory Coordination

Leader-memory coordination backend (`docs/architecture.md` §5):

- `K8sLeaseElection`: `LeaderElection` over a `coordination.k8s.io/v1 Lease` via `kube-rs` with
  `resourceVersion` CAS, `lease_duration`, `renew_deadline`, and strictly monotonic fencing tokens
  derived from `(leaseTransitions, holderIdentity)`.
- `K8sCoordNode`: Runs `LeaseStore`, `WorkQueue`, `TriggerDedup`, `ConcurrencyLimiter`,
  `WorkerRegistry`, and `RuntimeInspector` in memory on the elected leader (reusing
  `dse-coord-local`), serving follower pods over an internal HTTP JSON API.
- On failover, the new leader rebuilds state from `StateStore` checkpoints and the K8s `Lease`,
  bumping every fencing token strictly above both the previous leader's tokens and persisted
  checkpoint tokens.

## Security & Pod Network Hardening

1. **Shared Bearer Secret via `SecretProvider`**:
   - Every internal RPC request (`/internal/v1/*`) requires `Authorization: Bearer <secret>`.
   - Pods resolve the secret at startup through `dse_core::traits::SecretProvider` (for example
     `K8sSecretProvider` reading a Kubernetes `Secret` such as `dse/dse-rpc-secret/token`).
   - The secret is wrapped in `SharedSecret` (redacted in `Debug`/`Display`, never logged) and
     compared in constant time using SHA-256 + `subtle::ConstantTimeEq`.
2. **Bidirectional Leader Term Fencing (`x-dse-leader-term`)**:
   - Every RPC request and every leader response carries the Kubernetes `Lease` transition number
     in `x-dse-leader-term`.
   - Leaders reject requests carrying a lower term (`409 stale_term`) and step down immediately if
     a caller presents a higher term (`503 not_leader`).
   - Followers drop any reply whose `x-dse-leader-term` is missing or lower than their observed
     term.
3. **Configurable Listen Address (Avoid `0.0.0.0`)**:
   - Bind the internal RPC server explicitly to the pod's IP from the Kubernetes Downward API
     (e.g. `$(POD_IP):18081`) or loopback (`127.0.0.1:0` in local tests), not a wildcard address.
4. **Kubernetes `NetworkPolicy` (Required in Production)**:
   - Restrict ingress on the internal RPC port (`18081` in the example below) exclusively to `dse`
     pods so other workloads on the cluster network cannot reach the leader API even if a secret is
     misconfigured:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: dse-internal-rpc
  namespace: dse
spec:
  podSelector:
    matchLabels:
      app: dse
  policyTypes:
    - Ingress
  ingress:
    - from:
        - podSelector:
            matchLabels:
              app: dse
      ports:
        - protocol: TCP
          port: 18081
```
