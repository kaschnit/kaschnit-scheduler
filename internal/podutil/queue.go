package podutil

import (
	"github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
)

// GetQueueName returns the queue name label of the pod, or "" if nil or unset.
func GetQueueName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}

	return pod.Labels[scheduling.LabelKeyQueue]
}

// InSameQueue returns true if both pods belong to the same non-empty queue.
func InSameQueue(podA, podB *corev1.Pod) bool {
	podAQueue := GetQueueName(podA)
	if podAQueue == "" {
		return false
	}

	podBQueue := GetQueueName(podB)
	if podBQueue == "" {
		return false
	}

	return podAQueue == podBQueue
}
