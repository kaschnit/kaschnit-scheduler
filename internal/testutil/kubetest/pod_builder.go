package kubetest

import (
	schedulingapi "github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
)

func NewPod(name string, opts ...PodOption) *corev1.Pod {
	p := &corev1.Pod{
		Name: name,
	}

	for _, opt := range opts {
		opt(p)
	}

	return p
}

type PodOption func(*corev1.Pod)

func WithPodName(name string) PodOption {
	return func(p *corev1.Pod) {
		p.Name = name
	}
}

func WithPodNamespace(namespace string) PodOption {
	return func(p *corev1.Pod) {
		p.Namespace = namespace
	}
}

func WithPodSchedulerName(schedulerName string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.SchedulerName = schedulerName
	}
}

func AddPodContainer(containers ...corev1.Container) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.Containers = append(p.Spec.Containers, containers...)
	}
}

func WithQueue(queueName string) PodOption {
	return func(p *corev1.Pod) {
		if p.Labels == nil {
			p.Labels = make(map[string]string)
		}

		p.Labels[schedulingapi.LabelKeyQueue] = queueName
	}
}

func WithPriorityClass(priorityClassName string) PodOption {
	return func(p *corev1.Pod) {
		p.Spec.PriorityClassName = priorityClassName
	}
}
