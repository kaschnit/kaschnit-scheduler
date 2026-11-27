//go:build unit

package queue_test

import (
	"testing"

	schedv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
	"github.com/kaschnit/kaschnit-scheduler/internal/queue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

func TestPreemptionConfig(t *testing.T) {
	t.Run("zero-value config cannot preempt or be preempted", func(t *testing.T) {
		var cfg queue.PreemptionConfig
		assert.False(t, cfg.Preempts.CanPreempt())
		assert.False(t, cfg.PreemptedBy.CanBePreempted())
	})

	t.Run("PreemptionNothing short-circuits CanPreempt and CanBePreempted", func(t *testing.T) {
		cfg, err := queue.NewPreemptionConfigFromSpec(schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionNothing(),
			PreemptedBy: schedv1.PreemptionNothing(),
		})
		require.NoError(t, err)
		assert.False(t, cfg.Preempts.CanPreempt())
		assert.False(t, cfg.PreemptedBy.CanBePreempted())
	})

	t.Run("PreemptionEverything allows preemption", func(t *testing.T) {
		cfg, err := queue.NewPreemptionConfigFromSpec(schedv1.PreemptionSpec{
			Preempts:    schedv1.PreemptionEverything(),
			PreemptedBy: schedv1.PreemptionEverything(),
		})
		require.NoError(t, err)
		assert.True(t, cfg.Preempts.CanPreempt())
		assert.True(t, cfg.PreemptedBy.CanBePreempted())
		assert.True(t, cfg.Preempts.FromPods.Matches(labels.Set{"a": "b"}))
		assert.True(t, cfg.PreemptedBy.ToPods.Matches(labels.Set{}))
	})

	t.Run("invalid selector returns error and falls back to matching nothing", func(t *testing.T) {
		invalid := &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key:      "tier",
				Operator: "InvalidOperator",
				Values:   []string{"batch"},
			}},
		}
		cfg, err := queue.NewPreemptionConfigFromSpec(schedv1.PreemptionSpec{
			Preempts: schedv1.PreemptionRule{
				FromPods: invalid,
				ToPods:   &metav1.LabelSelector{},
			},
		})
		assert.Error(t, err)
		assert.False(t, cfg.Preempts.CanPreempt())
		assert.False(t, cfg.Preempts.FromPods.Matches(labels.Set{"tier": "batch"}))
	})
}
