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

	got := quotaawarepreempt.FindPotentialPreemptVictims(eval, []fwk.PodInfo{v1, v2, v3})
	require.Len(t, got, 1)
	assert.Equal(t, "v-eligible", got[0].GetPod().Name)
}
