//go:build unit

package podutil

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
)

func TestCompareImportanceAsc(t *testing.T) {
	t.Run("Sorts pods in ascending order", func(t *testing.T) {
		origPods := []*corev1.Pod{
			{
				Name: "pod-a",
				Spec: corev1.PodSpec{Priority: new(int32(50))},
			},
			{
				Name: "pod-b",
				Spec: corev1.PodSpec{Priority: new(int32(10))},
			},
			{
				Name: "pod-c",
				Spec: corev1.PodSpec{Priority: new(int32(30))},
			},
			{
				Name: "pod-d",
				Spec: corev1.PodSpec{Priority: new(int32(-100))},
			},
		}

		sortedPods := slices.Clone(origPods)
		sortedPods = append(sortedPods, sortedPods[2]) // duplicate entry

		slices.SortFunc(sortedPods, CompareImportanceAsc)

		assert.Equal(t, []*corev1.Pod{
			origPods[3],
			origPods[1],
			origPods[2],
			origPods[2],
			origPods[0],
		}, sortedPods)
	})
}

func TestCompareImportanceDesc(t *testing.T) {
	t.Run("Sorts pods in descending order", func(t *testing.T) {
		origPods := []*corev1.Pod{
			{
				Name: "pod-a",
				Spec: corev1.PodSpec{Priority: new(int32(50))},
			},
			{
				Name: "pod-b",
				Spec: corev1.PodSpec{Priority: new(int32(10))},
			},
			{
				Name: "pod-c",
				Spec: corev1.PodSpec{Priority: new(int32(30))},
			},
			{
				Name: "pod-d",
				Spec: corev1.PodSpec{Priority: new(int32(-100))},
			},
		}

		sortedPods := slices.Clone(origPods)
		sortedPods = append(sortedPods, sortedPods[2]) // duplicate entry

		slices.SortFunc(sortedPods, CompareImportanceDesc)

		assert.Equal(t, []*corev1.Pod{
			origPods[0],
			origPods[2],
			origPods[2],
			origPods[1],
			origPods[3],
		}, sortedPods)
	})
}
