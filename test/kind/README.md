# Local Testing with KIND

Spin up a local KIND cluster with `qsched` deployed and base `Queue` / `PriorityClass` resources applied:

```bash
make kind-deploy
make kind-status
```

Re-running `make kind-deploy` after code changes reuses the existing KIND cluster, reloads the newly built scheduler image, upgrades the Helm release (plus CRD), and restarts the scheduler deployment.

Try the sample workloads in [test/kind/pods](./test/kind/pods) (using the repo-pinned `kubectl` via `go tool kubectl --context kind-kind-scheduler-test`):

1. **Intra-queue quota preemption:**
   ```bash
   # Fill tenant-a's 1 CPU max quota with two low-priority 500m pods
   go tool kubectl --context kind-kind-scheduler-test apply -f test/kind/pods/victim.yaml
   make kind-status

   # A third low-priority pod cannot preempt and stays Pending (over quota)
   go tool kubectl --context kind-kind-scheduler-test apply -f test/kind/pods/over-quota.yaml

   # Apply a high-priority 500m pod -> preempts one low-priority victim and schedules
   go tool kubectl --context kind-kind-scheduler-test apply -f test/kind/pods/preemptor.yaml
   make kind-status
   ```
2. **Missing queue scheduling gate:**
   ```bash
   # Pod stays Pending because queue "ephemeral-team" does not exist yet
   go tool kubectl --context kind-kind-scheduler-test apply -f test/kind/pods/missing-queue-pod.yaml
   make kind-status

   # Creating the Queue immediately wakes and schedules the pod
   go tool kubectl --context kind-kind-scheduler-test apply -f test/kind/pods/missing-queue-crd.yaml
   make kind-status
   ```

Clean up sample pods or tear down the cluster when finished:

```bash
make kind-logs        # stream scheduler logs
make kind-clean  # delete sample pods and ephemeral queues
make kind-down      # delete the KIND cluster
```
