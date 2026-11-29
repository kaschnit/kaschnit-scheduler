//go:build unit

package quotaawarepreempt_test

import (
	"maps"
	"testing"

	"github.com/kaschnit/qsched/apis/scheduling"
	schedv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	"github.com/kaschnit/qsched/internal/alloc"
	"github.com/kaschnit/qsched/internal/plugins/quotaawarepreempt"
	"github.com/kaschnit/qsched/internal/queue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func registerTestPod(qm *queue.Manager, name, queueName string, prio int32, extraLabels map[string]string) *corev1.Pod {
	lbls := make(map[string]string, len(extraLabels)+1)
	maps.Copy(lbls, extraLabels)
	if queueName != "" {
		lbls[scheduling.LabelKeyQueue] = queueName
	}

	pod := &corev1.Pod{
		Name:   name,
		UID:    uuid.NewUUID(),
		Labels: lbls,
		Spec: corev1.PodSpec{
			Priority: new(prio),
		},
	}
	_ = qm.AddPodIfNotPresent(pod)

	return pod
}

func makePreemptionCfg(t *testing.T, spec schedv1.PreemptionSpec) queue.PreemptionConfig {
	t.Helper()
	cfg, err := queue.NewPreemptionConfigFromSpec(spec)
	require.NoError(t, err)
	return cfg
}

func TestPreemptEvaluator_QueuePath(t *testing.T) {
	t.Run("allows preemption when priority, egress, and ingress rules match", func(t *testing.T) {
		qm := queue.NewManager()
		qm.Put("q-a", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts: schedv1.PreemptionRule{
				FromPods: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "preemptor"}},
				ToPods:   &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "batch"}},
			},
			PreemptedBy: schedv1.PreemptionEverything(),
		})))
		qm.Put("q-b", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts: schedv1.PreemptionNothing(),
			PreemptedBy: schedv1.PreemptionRule{
				FromPods: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "preemptor"}},
				ToPods:   &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "batch"}},
			},
		})))

		preemptor := registerTestPod(qm, "p-high", "q-a", 100, map[string]string{"role": "preemptor"})
		eval := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor)

		assert.True(t, eval.CanPodPreemptOthers())
		assert.True(t, eval.CanPreemptPod(registerTestPod(qm, "v-low", "q-b", 50, map[string]string{"tier": "batch"})))

		// Priority must be strictly lower.
		assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-same", "q-b", 100, map[string]string{"tier": "batch"})))
		assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-higher", "q-b", 200, map[string]string{"tier": "batch"})))

		// Victim label must match egress ToPods and ingress ToPods.
		assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-wrong-label", "q-b", 50, map[string]string{"tier": "serving"})))

		// Queued preemptor cannot preempt non-queued pod.
		assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-unqueued", "", 50, map[string]string{"tier": "batch"})))

		// Nil victim is never preemptible.
		assert.False(t, eval.CanPreemptPod(nil))
	})

	t.Run("disallows preemption when pod PreemptionPolicy is Never", func(t *testing.T) {
		qm := queue.NewManager()
		qm.Put("q-a", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})))

		preemptor := registerTestPod(qm, "p-never", "q-a", 100, nil)
		preemptor.Spec.PreemptionPolicy = new(corev1.PreemptNever)

		eval := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor)
		assert.False(t, eval.CanPodPreemptOthers())
		assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-low", "q-a", 10, nil)))
	})

	t.Run("disallows preemption when queue Preempts or victim PreemptedBy is empty", func(t *testing.T) {
		qm := queue.NewManager()
		qm.Put("q-no-preempt", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionNothing(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})))
		qm.Put("q-protected", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionNothing(),
		})))

		evalNoPreempt := quotaawarepreempt.NewPreemptEvaluator(qm, registerTestPod(qm, "p1", "q-no-preempt", 100, nil))
		assert.False(t, evalNoPreempt.CanPodPreemptOthers())
		assert.False(t, evalNoPreempt.CanPreemptPod(registerTestPod(qm, "v1", "q-no-preempt", 10, nil)))

		evalProtected := quotaawarepreempt.NewPreemptEvaluator(qm, registerTestPod(qm, "p2", "q-protected", 100, nil))
		assert.True(t, evalProtected.CanPodPreemptOthers())
		assert.False(t, evalProtected.CanPreemptPod(registerTestPod(qm, "v2", "q-protected", 10, nil)))
	})

	t.Run("WouldBeOverMaxQuota reflects queue quota", func(t *testing.T) {
		qm := queue.NewManager()
		qm.Put("q-a", queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		})))

		smallPod := registerTestPod(qm, "p-small", "q-a", 100, nil)
		smallPod.Spec.Containers = []corev1.Container{{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
			},
		}}

		largePod := registerTestPod(qm, "p-large", "q-a", 100, nil)
		largePod.Spec.Containers = []corev1.Container{{
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")},
			},
		}}

		assert.False(t, quotaawarepreempt.NewPreemptEvaluator(qm, smallPod).WouldBeOverMaxQuota())
		assert.True(t, quotaawarepreempt.NewPreemptEvaluator(qm, largePod).WouldBeOverMaxQuota())
	})

	t.Run("guaranteed quota protects cross-queue victims at or below guarantee", func(t *testing.T) {
		qm := queue.NewManager()
		everything := makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})
		qm.Put("q-a",
			queue.WithPreemptionConfig(everything),
			queue.WithQuotaGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"),
			})),
		)
		qm.Put("q-b",
			queue.WithPreemptionConfig(everything),
			queue.WithQuotaGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"),
			})),
		)

		setCPU := func(p *corev1.Pod, cpu string) *corev1.Pod {
			p.Spec.Containers = []corev1.Container{{
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
				},
			}}
			return p
		}

		// q-a is below guarantee (2 < 4), intra-queue preemption is still allowed.
		pA := setCPU(registerTestPod(qm, "p-a", "q-a", 100, nil), "1")
		_ = qm.DeletePodIfPresent(pA) // pA is pending, not bound
		vA := registerTestPod(qm, "v-a", "q-a", 10, nil)
		_ = qm.DeletePodIfPresent(vA)
		setCPU(vA, "2")
		require.NoError(t, qm.AddPodIfNotPresent(vA))

		// q-b has 4 CPU used == 4 CPU guaranteed -> protected from q-a.
		vB1 := &corev1.Pod{
			Name:   "v-b1",
			UID:    uuid.NewUUID(),
			Labels: map[string]string{scheduling.LabelKeyQueue: "q-b"},
			Spec: corev1.PodSpec{
				Priority: new(int32(10)),
				Containers: []corev1.Container{{
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			},
		}
		require.NoError(t, qm.AddPodIfNotPresent(vB1))

		eval := quotaawarepreempt.NewPreemptEvaluator(qm, pA)
		assert.True(t, eval.CanPreemptPod(vA))
		assert.False(t, eval.CanPreemptPod(vB1))

		// Push q-b over guarantee (6 > 4) -> cross-queue preemption is now allowed.
		vB2 := &corev1.Pod{
			Name:   "v-b2",
			UID:    uuid.NewUUID(),
			Labels: map[string]string{scheduling.LabelKeyQueue: "q-b"},
			Spec: corev1.PodSpec{
				Priority: new(int32(10)),
				Containers: []corev1.Container{{
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					},
				}},
			},
		}
		require.NoError(t, qm.AddPodIfNotPresent(vB2))
		assert.True(t, eval.CanPreemptPod(vB2))
	})
}

func TestPreemptEvaluator_VanillaPath(t *testing.T) {
	qm := queue.NewManager()
	qm.Put("q-a", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
		Preempts:    schedv1.PreemptionEverything(),
		PreemptedBy: schedv1.PreemptionEverything(),
	})))

	preemptor := registerTestPod(qm, "p-vanilla", "", 100, nil)
	eval := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor)

	assert.True(t, eval.CanPodPreemptOthers())
	assert.False(t, eval.WouldBeOverMaxQuota())

	// Can preempt lower-priority non-queued pod.
	assert.True(t, eval.CanPreemptPod(registerTestPod(qm, "v-vanilla-low", "", 50, nil)))

	// Cannot preempt same/higher-priority non-queued pod.
	assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-vanilla-same", "", 100, nil)))

	// Cannot preempt queued pod (even if its queue does not exist in queueMgr).
	assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-queued-low", "q-a", 50, nil)))
	assert.False(t, eval.CanPreemptPod(registerTestPod(qm, "v-missing-queue", "nonexistent", 50, nil)))

	// Pod referencing a non-existent queue does not fall back to vanilla preemption.
	missingQEval := quotaawarepreempt.NewPreemptEvaluator(qm, registerTestPod(qm, "p-missing-q", "nonexistent", 100, nil))
	assert.False(t, missingQEval.CanPodPreemptOthers())
	assert.False(t, missingQEval.CanPreemptPod(registerTestPod(qm, "v-vanilla-low", "", 50, nil)))
	assert.False(t, missingQEval.CanPreemptPod(registerTestPod(qm, "v-queued-low", "q-a", 50, nil)))
	assert.False(t, missingQEval.WouldBeOverMaxQuota())

	// Nil victim returns false without panicking.
	assert.False(t, eval.CanPreemptPod(nil))

	// PreemptionPolicy=Never disallows vanilla preemption.
	neverPod := registerTestPod(qm, "p-never", "", 100, nil)
	neverPod.Spec.PreemptionPolicy = new(corev1.PreemptNever)
	assert.False(t, quotaawarepreempt.NewPreemptEvaluator(qm, neverPod).CanPodPreemptOthers())

	// Nil preemptor / nil queueMgr do not panic.
	nilEval := quotaawarepreempt.NewPreemptEvaluator(nil, nil)
	assert.False(t, nilEval.CanPodPreemptOthers())
	assert.False(t, nilEval.CanPreemptPod(registerTestPod(qm, "v", "", 10, nil)))
	assert.False(t, nilEval.WouldBeOverMaxQuota())
}

func TestFindPotentialPreemptVictims(t *testing.T) {
	qm := queue.NewManager()
	qm.Put("q-a", queue.WithPreemptionConfig(makePreemptionCfg(t, schedv1.PreemptionSpec{
		Preempts:    schedv1.PreemptionEverything(),
		PreemptedBy: schedv1.PreemptionEverything(),
	})))

	preemptor := registerTestPod(qm, "p-high", "q-a", 100, nil)
	eval := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor)

	v1, err := framework.NewPodInfo(registerTestPod(qm, "v-eligible", "q-a", 50, nil))
	require.NoError(t, err)
	v2, err := framework.NewPodInfo(registerTestPod(qm, "v-same-prio", "q-a", 100, nil))
	require.NoError(t, err)
	v3, err := framework.NewPodInfo(registerTestPod(qm, "v-unqueued", "", 10, nil))
	require.NoError(t, err)

	got := eval.FindPotentialPreemptVictims([]fwk.PodInfo{v1, v2, v3})
	require.Len(t, got, 1)
	assert.Equal(t, "v-eligible", got[0].GetPod().Name)

	t.Run("stops selecting cross-queue victims at guarantee floor in ascending priority order", func(t *testing.T) {
		qm := queue.NewManager()
		preemptionFreeForAll := makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})
		qm.Put("q-a",
			queue.WithPreemptionConfig(preemptionFreeForAll),
			queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100"),
			})),
			queue.WithQuotaGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"),
			})),
		)
		qm.Put("q-b",
			queue.WithPreemptionConfig(preemptionFreeForAll),
			queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("80"),
			})),
			queue.WithQuotaGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("4"),
			})),
		)

		newCPUPod := func(name, qName string, prio int32, cpu string, addToQM bool) fwk.PodInfo {
			p := &corev1.Pod{
				Name:   name,
				UID:    uuid.NewUUID(),
				Labels: map[string]string{scheduling.LabelKeyQueue: qName},
				Spec: corev1.PodSpec{
					Priority: new(prio),
					Containers: []corev1.Container{{
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
						},
					}},
				},
			}
			if addToQM {
				require.NoError(t, qm.AddPodIfNotPresent(p))
			}
			pi, err := framework.NewPodInfo(p)
			require.NoError(t, err)
			return pi
		}

		// q-a is below guarantee (2 < 4) and has an intra-queue victim.
		preemptor := newCPUPod("p-a", "q-a", 100, "2", false).GetPod()
		intraVictim := newCPUPod("v-a-low", "q-a", 20, "2", true)

		// q-b has 6 CPU used across 3 pods (guarantee is 4 CPU): only the lowest-priority pod should be selected.
		vBHigh := newCPUPod("v-b-80", "q-b", 80, "2", true)
		vBMid := newCPUPod("v-b-50", "q-b", 50, "2", true)
		vBLow := newCPUPod("v-b-10", "q-b", 10, "2", true)

		input := []fwk.PodInfo{vBHigh, vBMid, vBLow, intraVictim}
		got := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor).FindPotentialPreemptVictims(input)

		gotNames := make([]string, len(got))
		for i, pi := range got {
			gotNames[i] = pi.GetPod().Name
		}
		assert.ElementsMatch(t, []string{"v-b-10", "v-a-low"}, gotNames)

		// Caller's input slice must not be mutated.
		assert.Equal(t, "v-b-80", input[0].GetPod().Name)
		assert.Equal(t, "v-b-50", input[1].GetPod().Name)
		assert.Equal(t, "v-b-10", input[2].GetPod().Name)
	})

	t.Run("skips pods that only use under-guarantee resources when another resource is over guarantee", func(t *testing.T) {
		qm := queue.NewManager()
		preemptionFreeForAll := makePreemptionCfg(t, schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})
		qm.Put("q-a", queue.WithPreemptionConfig(preemptionFreeForAll))
		qm.Put("q-b",
			queue.WithPreemptionConfig(preemptionFreeForAll),
			queue.WithQuotaMax(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("40"),
				corev1.ResourceMemory: resource.MustParse("80Gi"),
			})),
			queue.WithQuotaGuaranteed(alloc.FromResourceList(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			})),
		)

		newResPod := func(name, qName string, prio int32, req corev1.ResourceList, addToQM bool) fwk.PodInfo {
			p := &corev1.Pod{
				Name:   name,
				UID:    uuid.NewUUID(),
				Labels: map[string]string{scheduling.LabelKeyQueue: qName},
				Spec: corev1.PodSpec{
					Priority: new(prio),
					Containers: []corev1.Container{{
						Resources: corev1.ResourceRequirements{
							Requests: req,
						},
					}},
				},
			}
			if addToQM {
				require.NoError(t, qm.AddPodIfNotPresent(p))
			}
			pi, err := framework.NewPodInfo(p)
			require.NoError(t, err)
			return pi
		}

		preemptor := newResPod("p-a", "q-a", 100, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, false).GetPod()

		// q-b total usage: 6 CPU (> 4 guaranteed), 6Gi memory (< 8Gi guaranteed).
		vMemOnly := newResPod("v-b-mem-only", "q-b", 5, corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, true)
		vCPUMem1 := newResPod("v-b-cpu-mem-1", "q-b", 10, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, true)
		vCPUMem2 := newResPod("v-b-cpu-mem-2", "q-b", 20, corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("4"),
			corev1.ResourceMemory: resource.MustParse("2Gi"),
		}, true)

		got := quotaawarepreempt.NewPreemptEvaluator(qm, preemptor).
			FindPotentialPreemptVictims([]fwk.PodInfo{vMemOnly, vCPUMem1, vCPUMem2})

		// v-b-mem-only is skipped (memory is under guarantee).
		// v-b-cpu-mem-1 is selected (CPU is over guarantee) and brings CPU to 4 == guaranteed,
		// so v-b-cpu-mem-2 is not selected.
		require.Len(t, got, 1)
		assert.Equal(t, "v-b-cpu-mem-1", got[0].GetPod().Name)
	})
}
