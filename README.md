# qsched

An out-of-tree kube-scheduler built using the [Scheduling Framework](https://kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/).

## Overview

What do I do with this plugin?
* Create `Queue` custom resources (`queues.scheduling.qsched.io`) that define quota and preemption configuration.
* Assign a `Pod` to a `Queue` via the `scheduling.qsched.io/queue` pod label and target the scheduler profile via the pod's `spec.schedulerName` (`qsched` by default in the Helm chart).
* Quotas and preemption configurations are enforced on each pod at scheduling-time based on the `Queue` definition of the assigned pod.
* Built against the Kubernetes version defined in [go.mod](./go.mod).

## Features

### Quotas

* Configurable quotas per queue on any kind of resource:
  * Vanilla resources such as `cpu`, `memory`, `pods`, and `ephemeral-storage`.
  * Extended resources such as `nvidia.com/gpu`.
* If a resource is not defined, the quota is implicitly the total available resource across the cluster.
* Quotas act as a scheduling gate, not a pod creation gate. Pods referencing a non-existent `Queue` are held unschedulable (and cannot preempt) until that `Queue` is created.
* Quota usage is reported per queue for observability. The effective quota max and effective quota guaranteed (reconciling defined quotas, unset resources, and cluster capacity) are also reported. This is managed by a queue controller whose leader is elected separately from the scheduler's leader.
* No room in quota can trigger preemption in order to free up quota.
* Quota "max" per queue which is a hard limit on how much resource per queue can be used.
* Quota "guarantees" per queue, which define a threshold that prevents preemption of pods in the queue if it is not exceeded.

### Preemption

* Quota-aware - delete lower-priority pods from the same queue as a higher-priority pod to free up quota for the higher-priority pod.
* Quota guarantees - protect pods in queue A being preempted by pods in queue B if queue A's usage is under its guarantee.
* Capacity-aware - delete lower-priority pods from any eligible queue to free up node capacity.
* Queued vs. unqueued isolation - pods assigned to a queue cannot preempt pods without a queue, and unqueued pods cannot preempt queued pods.
* Granular preemption - flexibly define which pods can preempt, which pods can be preempted, and who can preempt who, via standard label selectors.
* Both-sides preemption consent - for pod A to preempt pod B, A's queue must opt-in to allow preempting B, and B's queue must opt-in to allow being preempted by pod A. This can work whether or not A and B share a queue.

### Workload Ordering

The default Helm profile enables `WorkloadOrderSort`. It breaks ties in pod priority by the optional `scheduling.qsched.io/workload-order` label (an
unsigned decimal integer), lower values first. Pods without a valid value sort
after those with one; invalid values also produce a warning event. Ties use the
scheduler queue timestamp. Pod groups are treated as unordered.

Workload order does not set aside capacity or change preemption, and does not
guarantee strict FIFO behavior under contention. See the [design](./design/workload-ordering.md)
for details.

All scheduler profiles must use the same queue-sort plugin. This is a documented limitation of the Kubernetes Scheduling Framework. To restore the
default Kubernetes `PrioritySort`, remove `WorkloadOrderSort` from `plugins.multiPoint.enabled` and `PrioritySort` from `plugins.multiPoint.disabled` for every
profile in your Helm values. When adding profiles, configure each one's
queue-sort plugin to match the others.

### Default Kube-Scheduler Behavior

This scheduler maintains most default kube-scheduler behavior, disabling plugins whose behavior overlap in a conflicting way (e.g. `DefaultPreemption`). These conflicting plugins are disabled by default in the Helm chart; they can be enabled, but enabling them is not recommended, as it may lead to unexpected behavior.

## Installing / Deploying

The recommended installation is using the [Helm chart](./charts/qsched/). See [values.yaml](./charts/qsched/values.yaml) for available configurations and documentation on these configurations.

This scheduler can be deployed in two ways:
* Static pod (recommended, more difficult) - replace the control plane's default `kube-scheduler` static pods by using an image build for this scheduler's plugins. This tends to be difficult because it requires the necessary CRDs to exist before the scheduler starts; the difficulty is that the cluster is often not considered healthy by tooling until the scheduler starts (circular dependency between scheduler startup and CRD existence).
* Separate deployment (easy) - An entirely separate deployment of `kube-scheduler`; deployed as "normal" pods rather than static pods. This may be necessary on managed Kubernetes clusters like Amazon EKS. This generally should work fine with minimal scheduling conflicts as long as the majority of pods opt in to using this scheduler's profile.


## Development

### Prerequisites
- `go` version v1.21+ (minumum version for go toolchains support)
- `make` command for running `Makefile` targets
- `docker` command for running containerized scripts and tests

### Development Tasks

Run `make help` to see all tasks for development. See [Makefile](./Makefile) for details.
