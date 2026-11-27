//go:build unit

package podutil_test

import (
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/internal/podutil"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPolicyAllowsPreemption(t *testing.T) {
	assert.False(t, podutil.PolicyAllowsPreemption(nil))
	assert.True(t, podutil.PolicyAllowsPreemption(&corev1.Pod{}))
	assert.True(t, podutil.PolicyAllowsPreemption(&corev1.Pod{
		Spec: corev1.PodSpec{PreemptionPolicy: new(corev1.PreemptionPolicy(""))},
	}))
	assert.True(t, podutil.PolicyAllowsPreemption(&corev1.Pod{
		Spec: corev1.PodSpec{PreemptionPolicy: new(corev1.PreemptLowerPriority)},
	}))
	assert.False(t, podutil.PolicyAllowsPreemption(&corev1.Pod{
		Spec: corev1.PodSpec{PreemptionPolicy: new(corev1.PreemptNever)},
	}))
	assert.False(t, podutil.PolicyAllowsPreemption(&corev1.Pod{
		Spec: corev1.PodSpec{PreemptionPolicy: new(corev1.PreemptionPolicy("Unknown"))},
	}))
}

func TestTerminatingByPreemption(t *testing.T) {
	now := metav1.Now()
	preemptionCond := corev1.PodCondition{
		Type:   corev1.DisruptionTarget,
		Status: corev1.ConditionTrue,
		Reason: corev1.PodReasonPreemptionByScheduler,
	}

	// Not deleted even if condition is present.
	assert.False(t, podutil.TerminatingByPreemption(&corev1.Pod{
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{preemptionCond}},
	}))

	// Deleted without DisruptionTarget condition (normal deletion).
	assert.False(t, podutil.TerminatingByPreemption(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now},
	}))

	// Deleted with wrong reason.
	assert.False(t, podutil.TerminatingByPreemption(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type:   corev1.DisruptionTarget,
			Status: corev1.ConditionTrue,
			Reason: "TerminationByKubelet",
		}}},
	}))

	// Deleted with PreemptionByScheduler condition.
	assert.True(t, podutil.TerminatingByPreemption(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{preemptionCond}},
	}))
}

func TestPodTerminalStates(t *testing.T) {
	assert.True(t, podutil.IsTerminal(nil))
	assert.False(t, podutil.IsNonTerminal(nil))

	for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
		pod := &corev1.Pod{Status: corev1.PodStatus{Phase: phase}}
		assert.True(t, podutil.IsTerminal(pod), "phase=%s", phase)
		assert.False(t, podutil.IsNonTerminal(pod), "phase=%s", phase)
	}

	for _, phase := range []corev1.PodPhase{corev1.PodPending, corev1.PodRunning} {
		pod := &corev1.Pod{Status: corev1.PodStatus{Phase: phase}}
		assert.False(t, podutil.IsTerminal(pod), "phase=%s", phase)
		assert.True(t, podutil.IsNonTerminal(pod), "phase=%s", phase)
	}

	unknownPod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodUnknown}}
	assert.False(t, podutil.IsTerminal(unknownPod))
	assert.False(t, podutil.IsNonTerminal(unknownPod))
}
