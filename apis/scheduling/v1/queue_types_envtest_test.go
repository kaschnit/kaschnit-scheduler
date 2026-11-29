//go:build envtest

package v1_test

import (
	"testing"

	schedulingv1 "github.com/kaschnit/qsched/apis/scheduling/v1"
	schedclients "github.com/kaschnit/qsched/client/clientset/scheduling"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestQueueCRDCreation_EnvTest(t *testing.T) {
	cluster := kubetest.StartEnvTestCluster(t)

	schedClienset, err := schedclients.NewForConfig(cluster.RESTConfig())
	require.NoError(t, err)

	t.Run("successfully creates", func(t *testing.T) {
		_, err := schedClienset.SchedulingV1().Queues().Create(t.Context(), &schedulingv1.Queue{
			Name: "valid-queue",
			Spec: schedulingv1.QueueSpec{
				Quota: schedulingv1.QuotaSpec{
					Max: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("8Gi"),
					},
					Guaranteed: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
				},
			},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
	})
}
