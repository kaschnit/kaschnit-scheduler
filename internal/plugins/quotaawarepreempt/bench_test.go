//go:build unit

package quotaawarepreempt

import (
	"fmt"
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	schedv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/alloc"
	"github.com/kaschnit/kaschnit-scheduler/internal/queue"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	schedcache "k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	schedmetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	schedtesting "k8s.io/kubernetes/pkg/scheduler/testing/framework"
)

func init() {
	schedmetrics.Register()
}

type noopPodNominator struct{}

func (noopPodNominator) AddNominatedPod(klog.Logger, fwk.PodInfo, *fwk.NominatingInfo) {}
func (noopPodNominator) DeleteNominatedPodIfExists(*corev1.Pod)                        {}
func (noopPodNominator) UpdateNominatedPod(klog.Logger, *corev1.Pod, fwk.PodInfo)      {}
func (noopPodNominator) NominatedPodsForNode(string) []fwk.PodInfo                   { return nil }

func buildBenchCluster(
	b *testing.B,
	numNodes int,
	numQueues int,
	numPods int,
) (*queue.Manager, framework.Framework, []*corev1.Pod, []*corev1.Node) {
	b.Helper()

	nodes := make([]*corev1.Node, numNodes)
	nodeAlloc := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("32"),
		corev1.ResourceMemory: resource.MustParse("64Gi"),
		corev1.ResourcePods:   resource.MustParse("110"),
	}
	for i := range numNodes {
		nodes[i] = &corev1.Node{
			Name: fmt.Sprintf("node-%d", i),
			UID:  types.UID(fmt.Sprintf("node-uid-%d", i)),
			Status: corev1.NodeStatus{
				Capacity:    nodeAlloc,
				Allocatable: nodeAlloc,
			},
		}
	}

	preemptCfg, err := queue.NewPreemptionConfigFromSpec(schedv1.PreemptionSpec{
		Preempts:    schedv1.PreemptionEverything(),
		PreemptedBy: schedv1.PreemptionEverything(),
	})
	require.NoError(b, err)

	qm := queue.NewManager()
	for i := range numQueues {
		qm.Put(fmt.Sprintf("q-%d", i),
			queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("100000"),
				corev1.ResourceMemory: resource.MustParse("100000Gi"),
			})),
			queue.WithPreemptionConfig(preemptCfg),
		)
	}

	pods := make([]*corev1.Pod, numPods)
	for i := range numPods {
		qName := fmt.Sprintf("q-%d", i%numQueues)
		pods[i] = &corev1.Pod{
			Name:      fmt.Sprintf("pod-%d", i),
			Namespace: "default",
			UID:       types.UID(fmt.Sprintf("pod-uid-%d", i)),
			Labels:    map[string]string{scheduling.LabelKeyQueue: qName},
			Spec: corev1.PodSpec{
				NodeName: fmt.Sprintf("node-%d", i%numNodes),
				Priority: new(int32(0)),
				Containers: []corev1.Container{{
					Name:  "c",
					Image: "pause",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("128Mi"),
						},
					},
				}},
			},
		}
		require.NoError(b, qm.AddPodIfNotPresent(pods[i]))
	}

	snapshot := schedcache.NewSnapshot(pods, nodes)

	fitFactory := schedruntime.FactoryAdapter(feature.Features{}, noderesources.NewFit)
	fh, err := schedtesting.NewFramework(
		b.Context(),
		[]schedtesting.RegisterPluginFunc{
			schedtesting.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
			schedtesting.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
			schedtesting.RegisterPluginAsExtensions(noderesources.Name, fitFactory, "PreFilter", "Filter"),
		},
		"bench-profile",
		schedruntime.WithSnapshotSharedLister(snapshot),
		schedruntime.WithPodNominator(noopPodNominator{}),
	)
	require.NoError(b, err)

	return qm, fh, pods, nodes
}

func BenchmarkPreFilter(b *testing.B) {
	logger, _ := ktesting.NewTestContext(b)

	cases := []struct {
		name      string
		numNodes  int
		numQueues int
		numPods   int
	}{
		{name: "50nodes_10queues_500pods", numNodes: 50, numQueues: 10, numPods: 500},
		{name: "500nodes_20queues_10000pods", numNodes: 500, numQueues: 20, numPods: 10000},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			qm, fh, _, _ := buildBenchCluster(b, tc.numNodes, tc.numQueues, tc.numPods)
			plugin := &Plugin{
				queueMgr: qm,
				logger:   logger,
				fh:       fh,
			}

			incomingPod := &corev1.Pod{
				Name:      "incoming",
				Namespace: "default",
				UID:       "incoming-uid",
				Labels:    map[string]string{scheduling.LabelKeyQueue: "q-0"},
				Spec: corev1.PodSpec{
					Priority: new(int32(100)),
					Containers: []corev1.Container{{
						Name:  "c",
						Image: "pause",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("128Mi"),
							},
						},
					}},
				},
			}

			state := framework.NewCycleState()
			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				_, status := plugin.PreFilter(b.Context(), state, incomingPod, nil)
				if !status.IsSuccess() {
					b.Fatalf("unexpected PreFilter status: %v", status)
				}
			}
		})
	}
}

func BenchmarkFindPotentialPreemptVictims(b *testing.B) {
	qm, fh, _, _ := buildBenchCluster(b, 1, 5, 50)
	nodeInfo, err := fh.SnapshotSharedLister().NodeInfos().Get("node-0")
	require.NoError(b, err)
	nodePods := nodeInfo.GetPods()

	preemptorPod := &corev1.Pod{
		Name:   "preemptor",
		UID:    "preemptor-uid",
		Labels: map[string]string{scheduling.LabelKeyQueue: "q-0"},
		Spec: corev1.PodSpec{
			Priority: new(int32(100)),
		},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		eval := NewPreemptEvaluator(qm, preemptorPod)
		victims := FindPotentialPreemptVictims(eval, nodePods)
		if len(victims) == 0 {
			b.Fatal("expected victims")
		}
	}
}

func BenchmarkSelectVictimsOnNode(b *testing.B) {
	logger, _ := ktesting.NewTestContext(b)

	// 1 node with 32 CPU, 32 1-CPU pods -> full node.
	qm, fh, _, _ := buildBenchCluster(b, 1, 4, 32)
	origNodeInfo, err := fh.SnapshotSharedLister().NodeInfos().Get("node-0")
	require.NoError(b, err)

	preemptorPod := &corev1.Pod{
		Name:      "preemptor",
		Namespace: "default",
		UID:       "preemptor-uid",
		Labels:    map[string]string{scheduling.LabelKeyQueue: "q-0"},
		Spec: corev1.PodSpec{
			Priority: new(int32(100)),
			Containers: []corev1.Container{{
				Name:  "c",
				Image: "pause",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
			}},
		},
	}

	pdbs := []*policyv1.PodDisruptionBudget{
		{
			Name: "pdb-0", Namespace: "default",
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{scheduling.LabelKeyQueue: "q-1"}},
			},
			Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 1},
		},
	}

	p := &preemptor{
		logger: logger,
		fh:     fh,
	}

	baseState := framework.NewCycleState()
	_, preStatus, _ := fh.RunPreFilterPlugins(b.Context(), baseState, preemptorPod)
	require.True(b, preStatus.IsSuccess(), "unexpected RunPreFilterPlugins status: %v", preStatus)
	writeQueueSnapshot(baseState, newQueueSnapshotState(qm))

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		nodeInfo := origNodeInfo.Snapshot()
		state := baseState.Clone()
		b.StartTimer()

		victims, _, status := p.SelectVictimsOnNode(b.Context(), state, preemptorPod, nodeInfo, nil, pdbs)
		if !status.IsSuccess() || len(victims) == 0 {
			b.Fatalf("expected victims, got len=%d status=%v", len(victims), status)
		}
	}
}
