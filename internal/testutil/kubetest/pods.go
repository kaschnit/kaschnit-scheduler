package kubetest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
)

// CreatePod creates a pod in the harness namespace configured for the test scheduler.
func (h *Harness) CreatePod(tb testing.TB, opts ...PodOption) *corev1.Pod {
	tb.Helper()

	opts = append(
		[]PodOption{
			WithPodNamespace(h.Namespace),
			WithPodSchedulerName(SchedulerName),
		},
		opts...,
	)

	pod, err := h.k8sClient.CoreV1().Pods(h.Namespace).Create(
		tb.Context(),
		NewPod(string(uuid.NewUUID()), opts...),
		metav1.CreateOptions{},
	)
	require.NoError(tb, err, "failed to create pod")

	return pod
}

// GetPod fetches a pod by name from the harness namespace.
func (h *Harness) GetPod(ctx context.Context, name string) (*corev1.Pod, error) {
	return h.k8sClient.CoreV1().Pods(h.Namespace).Get(ctx, name, metav1.GetOptions{})
}

// ListPods lists all pods in the harness namespace.
func (h *Harness) ListPods(ctx context.Context) (*corev1.PodList, error) {
	return h.k8sClient.CoreV1().Pods(h.Namespace).List(ctx, metav1.ListOptions{})
}

// UpdatePod updates a pod in the harness namespace.
func (h *Harness) UpdatePod(tb testing.TB, pod *corev1.Pod) *corev1.Pod {
	tb.Helper()

	updated, err := h.k8sClient.CoreV1().Pods(h.Namespace).Update(tb.Context(), pod, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update pod %s", pod.Name)

	return updated
}

// UpdatePodStatus updates a pod's status subresource in the harness namespace.
func (h *Harness) UpdatePodStatus(tb testing.TB, pod *corev1.Pod) *corev1.Pod {
	tb.Helper()

	updated, err := h.k8sClient.CoreV1().Pods(h.Namespace).UpdateStatus(tb.Context(), pod, metav1.UpdateOptions{})
	require.NoError(tb, err, "failed to update pod status %s", pod.Name)

	return updated
}

// DeletePod deletes a pod by name in the harness namespace.
func (h *Harness) DeletePod(tb testing.TB, name string) {
	tb.Helper()

	err := h.k8sClient.CoreV1().Pods(h.Namespace).Delete(tb.Context(), name, metav1.DeleteOptions{
		GracePeriodSeconds: new(int64(0)),
	})
	require.NoError(tb, err, "failed to delete pod %s", name)
}

func (h *Harness) deleteAllPods(ctx context.Context) error {
	return h.k8sClient.CoreV1().Pods(h.Namespace).DeleteCollection(ctx,
		metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		}, metav1.ListOptions{})
}

func WithDummyContainer(requests corev1.ResourceList) PodOption {
	if requests == nil {
		requests = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		}
	}

	return func(p *corev1.Pod) {
		p.Spec.Containers = []corev1.Container{{
			Name:  "test-container",
			Image: "fake-image",
			Resources: corev1.ResourceRequirements{
				Requests: requests,
				Limits:   requests,
			},
		}}
	}
}
