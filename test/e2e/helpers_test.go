//go:build e2e

package e2e_test

import (
	schedulingv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func cpuMem(cpu, mem string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(mem),
	}
}

func newQueue(name string, max corev1.ResourceList, preemption schedulingv1.PreemptionSpec) *schedulingv1.Queue {
	return &schedulingv1.Queue{
		Name: name,
		Spec: schedulingv1.QueueSpec{
			Quota: schedulingv1.QuotaSpec{
				Max: max,
			},
			Preemption: preemption,
		},
	}
}
