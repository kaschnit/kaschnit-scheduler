//go:build unit

package queue_test

import (
	"testing"

	"github.com/kaschnit/kaschnit-scheduler/internal/alloc"
	"github.com/kaschnit/kaschnit-scheduler/internal/queue"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func TestQuota(t *testing.T) {
	t.Run("quota counting", func(t *testing.T) {
		quota := queue.NewQuota(nil)
		pod1 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
		pod2 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(2, resource.DecimalSI)})

		t.Run("add pods to quota", func(t *testing.T) {
			// Add pod1 cpu
			quota.AddPodIfNotPresent(pod1)
			assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1},
				*quota.Used().ToFrameworkResource())
			assert.True(t, quota.ContainsPod(pod1))

			// Add pod2 cpu
			quota.AddPodIfNotPresent(pod2)
			assert.Equal(t, framework.Resource{MilliCPU: 3000, AllowedPodNumber: 2},
				*quota.Used().ToFrameworkResource())

			t.Run("idempotent", func(t *testing.T) {
				// Add pod1 cpu again does nothing
				quota.AddPodIfNotPresent(pod1)
				assert.Equal(t, framework.Resource{MilliCPU: 3000, AllowedPodNumber: 2},
					*quota.Used().ToFrameworkResource())
			})
		})

		t.Run("delete pods from quota", func(t *testing.T) {
			// Delete pod1 cpu
			quota.DeletePodIfPresent(pod1)
			assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
				*quota.Used().ToFrameworkResource())

			t.Run("idempotent", func(t *testing.T) {
				// Remove pod1 again does nothing
				quota.DeletePodIfPresent(pod1)
				assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
					*quota.Used().ToFrameworkResource()) // No change
			})

			t.Run("delete random pod does nothing", func(t *testing.T) {
				podNotInQuota := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
				quota.DeletePodIfPresent(podNotInQuota)
				assert.Equal(t, framework.Resource{MilliCPU: 2000, AllowedPodNumber: 1},
					*quota.Used().ToFrameworkResource()) // No change
			})

			// Delete pod2 cpu
			quota.DeletePodIfPresent(pod2)
			assert.Equal(t, framework.Resource{}, *quota.Used().ToFrameworkResource())

			t.Run("delete random pod from empty quota does nothing", func(t *testing.T) {
				podNotInQuota := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: *resource.NewQuantity(1, resource.DecimalSI)})
				quota.DeletePodIfPresent(podNotInQuota)
				assert.Equal(t, framework.Resource{}, *quota.Used().ToFrameworkResource())
			})
		})
	})

	t.Run("WouldPutOverMax", func(t *testing.T) {
		q := queue.NewQuota(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("3"),
		}))
		q.AddPodIfNotPresent(newPodWithReq(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		}))

		// Exactly at max fits.
		assert.False(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"),
		})))
		// Over max fails.
		assert.True(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("2"),
		})))
		// Unconstrained resource does not trigger over-max.
		assert.False(t, q.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("64Gi"),
		})))
		// Nil quota never exceeds.
		var nilQuota *queue.Quota
		assert.False(t, nilQuota.WouldPutOverMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("100"),
		})))
	})

	t.Run("DeletePodsFunc", func(t *testing.T) {
		q := queue.NewQuota(nil)
		keep := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
		drop := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")})
		q.AddPodIfNotPresent(keep, drop)

		q.DeletePodsFunc(func(p *corev1.Pod) bool {
			return p.UID == drop.UID
		})

		assert.True(t, q.ContainsPod(keep))
		assert.False(t, q.ContainsPod(drop))
		assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1}, *q.Used().ToFrameworkResource())
	})

	t.Run("Clone isolates mutations", func(t *testing.T) {
		orig := queue.NewQuota(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		}))
		pod1 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
		pod2 := newPodWithReq(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")})
		orig.AddPodIfNotPresent(pod1)

		clone := orig.Clone()
		clone.AddPodIfNotPresent(pod2)
		clone.SetMax(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("10"),
		}))

		assert.True(t, clone.ContainsPod(pod2))
		assert.False(t, orig.ContainsPod(pod2))
		assert.Equal(t, framework.Resource{MilliCPU: 1000, AllowedPodNumber: 1}, *orig.Used().ToFrameworkResource())
		assert.True(t, orig.Max().Equal(alloc.FromResourceList(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("4"),
		})))
	})
}

func newPodWithReq(req corev1.ResourceList) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-" + string(uuid.NewUUID()),
			Namespace: "default",
			UID:       uuid.NewUUID(),
		},
		Spec: corev1.PodSpec{
			Resources: &corev1.ResourceRequirements{
				Requests: req,
			},
		},
	}
}
