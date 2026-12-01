package podutil

import (
	"fmt"
	"strconv"

	"github.com/kaschnit/qsched/apis/scheduling"
	corev1 "k8s.io/api/core/v1"
)

// GetWorkloadOrder returns the order, whether the label is present, and any parsing error.
func GetWorkloadOrder(pod *corev1.Pod) (uint64, bool, error) {
	if pod == nil {
		return 0, false, nil
	}

	value, present := pod.Labels[scheduling.LabelKeyWorkloadOrder]
	if !present {
		return 0, false, nil
	}

	order, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, true, fmt.Errorf("invalid %s label %q: %w", scheduling.LabelKeyWorkloadOrder, value, err)
	}

	return order, true, nil
}
