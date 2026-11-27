//go:build unit

package quotaawarepreempt_test

import (
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/internal/plugins/quotaawarepreempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func TestCheckPodRemovalViolations(t *testing.T) {
	newPodInfo := func(name, ns string, lbls map[string]string) fwk.PodInfo {
		t.Helper()
		pi, err := framework.NewPodInfo(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: ns,
				Labels:    lbls,
			},
		})
		require.NoError(t, err)
		return pi
	}

	t.Run("respects disruptionsAllowed budget and preserves order", func(t *testing.T) {
		p1 := newPodInfo("p1", "default", map[string]string{"app": "web"})
		p2 := newPodInfo("p2", "default", map[string]string{"app": "web"})
		p3 := newPodInfo("p3", "default", map[string]string{"app": "web"})

		pdb := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: "web-pdb", Namespace: "default"},
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			},
			Status: policyv1.PodDisruptionBudgetStatus{
				DisruptionsAllowed: 1,
			},
		}

		res := quotaawarepreempt.CheckPodRemovalViolations([]fwk.PodInfo{p1, p2, p3}, []*policyv1.PodDisruptionBudget{pdb})
		require.Len(t, res.NonViolatingPods, 1)
		assert.Equal(t, "p1", res.NonViolatingPods[0].GetPod().Name)

		require.Len(t, res.ViolatingPods, 2)
		assert.Equal(t, "p2", res.ViolatingPods[0].GetPod().Name)
		assert.Equal(t, "p3", res.ViolatingPods[1].GetPod().Name)
	})

	t.Run("enforces namespace scoping, empty selector, and already-disrupted pods", func(t *testing.T) {
		alreadyDisrupted := newPodInfo("p-disrupted", "default", map[string]string{"app": "web"})
		otherNS := newPodInfo("p-other-ns", "other", map[string]string{"app": "web"})
		unlabeled := newPodInfo("p-unlabeled", "default", nil)
		violating := newPodInfo("p-violating", "default", map[string]string{"app": "web"})

		pdbs := []*policyv1.PodDisruptionBudget{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "web-pdb", Namespace: "default"},
				Spec: policyv1.PodDisruptionBudgetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				},
				Status: policyv1.PodDisruptionBudgetStatus{
					DisruptionsAllowed: 0,
					DisruptedPods:      map[string]metav1.Time{"p-disrupted": metav1.Now()},
				},
			},
			{
				// Empty selector matches nothing per Kubernetes PDB semantics.
				ObjectMeta: metav1.ObjectMeta{Name: "empty-pdb", Namespace: "default"},
				Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{}},
				Status:     policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 0},
			},
		}

		res := quotaawarepreempt.CheckPodRemovalViolations(
			[]fwk.PodInfo{alreadyDisrupted, otherNS, unlabeled, violating},
			pdbs,
		)
		assert.Len(t, res.NonViolatingPods, 3)
		require.Len(t, res.ViolatingPods, 1)
		assert.Equal(t, "p-violating", res.ViolatingPods[0].GetPod().Name)
	})
}
