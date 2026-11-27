//go:build unit

package pods_test

import (
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	"github.com/kaschnit/kaschnit-scheduler/internal/pods"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGetQueueName(t *testing.T) {
	assert.Equal(t, "", pods.GetQueueName(nil))
	assert.Equal(t, "", pods.GetQueueName(&corev1.Pod{}))
	assert.Equal(t, "tenant-a", pods.GetQueueName(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
		},
	}))
}

func TestInSameQueue(t *testing.T) {
	podA1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
		},
	}
	podA2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{scheduling.LabelKeyQueue: "tenant-a"},
		},
	}
	podB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{scheduling.LabelKeyQueue: "tenant-b"},
		},
	}
	podNoQueue := &corev1.Pod{}

	assert.True(t, pods.InSameQueue(podA1, podA2))
	assert.False(t, pods.InSameQueue(podA1, podB))
	assert.False(t, pods.InSameQueue(podA1, podNoQueue))
	assert.False(t, pods.InSameQueue(podNoQueue, podNoQueue))
	assert.False(t, pods.InSameQueue(nil, podA1))
	assert.False(t, pods.InSameQueue(podA1, nil))
}
