//go:build unit

package podutil_test

import (
	"testing"

	"github.com/kaschnit/qsched/apis/scheduling"
	"github.com/kaschnit/qsched/internal/podutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestGetWorkloadOrder(t *testing.T) {
	tests := []struct {
		name    string
		pod     *corev1.Pod
		order   uint64
		present bool
		invalid bool
	}{
		{
			name: "nil pod",
		},
		{
			name: "missing label",
			pod:  &corev1.Pod{},
		},
		{
			name:    "zero",
			pod:     podWithWorkloadOrder("0"),
			present: true,
		},
		{
			name:    "decimal value",
			pod:     podWithWorkloadOrder("1735689600000"),
			order:   1735689600000,
			present: true,
		},
		{
			name:    "leading zeroes",
			pod:     podWithWorkloadOrder("00042"),
			order:   42,
			present: true,
		},
		{
			name:    "maximum",
			pod:     podWithWorkloadOrder("18446744073709551615"),
			order:   ^uint64(0),
			present: true,
		},
		{
			name:    "empty",
			pod:     podWithWorkloadOrder(""),
			present: true,
			invalid: true,
		},
		{
			name:    "overflow",
			pod:     podWithWorkloadOrder("18446744073709551616"),
			present: true,
			invalid: true,
		},
		{
			name:    "negative",
			pod:     podWithWorkloadOrder("-1"),
			present: true,
			invalid: true,
		},
		{
			name:    "positive sign",
			pod:     podWithWorkloadOrder("+1"),
			present: true,
			invalid: true,
		},
		{
			name:    "whitespace",
			pod:     podWithWorkloadOrder(" 1"),
			present: true,
			invalid: true,
		},
		{
			name:    "non-decimal",
			pod:     podWithWorkloadOrder("1a"),
			present: true,
			invalid: true,
		},
		{
			name:    "decimal point",
			pod:     podWithWorkloadOrder("1.0"),
			present: true,
			invalid: true,
		},
		{
			name:    "unicode digit",
			pod:     podWithWorkloadOrder("１"),
			present: true,
			invalid: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order, present, err := podutil.GetWorkloadOrder(tt.pod)
			assert.Equal(t, tt.order, order)
			assert.Equal(t, tt.present, present)
			if tt.invalid {
				require.Error(t, err)
				assert.Contains(t, err.Error(), scheduling.LabelKeyWorkloadOrder)
				assert.Contains(t, err.Error(), tt.pod.Labels[scheduling.LabelKeyWorkloadOrder])
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func podWithWorkloadOrder(value string) *corev1.Pod {
	return &corev1.Pod{
		Labels: map[string]string{
			scheduling.LabelKeyWorkloadOrder: value,
		},
	}
}
