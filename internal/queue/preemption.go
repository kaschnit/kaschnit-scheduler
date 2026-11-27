package queue

import (
	"errors"

	schedv1 "github.com/kaschnit/kaschnit-scheduler/apis/scheduling/v1"
)

// NewPreemptionConfigFromSpec converts the API preemption spec to [PreemptionConfig].
func NewPreemptionConfigFromSpec(spec schedv1.PreemptionSpec) (PreemptionConfig, error) {
	var errs error

	preempts, err := makePreemptionRuleFromSpecRule(spec.Preempts)
	if err != nil {
		errs = errors.Join(errs, err)
	}

	preemptedBy, err := makePreemptionRuleFromSpecRule(spec.PreemptedBy)
	if err != nil {
		errs = errors.Join(errs, err)
	}

	return PreemptionConfig{
		Preempts:    PreemptsRule(preempts),
		PreemptedBy: PreemptedByRule(preemptedBy),
	}, errs
}

type PreemptionConfig struct {
	Preempts    PreemptsRule
	PreemptedBy PreemptedByRule
}

type PreemptsRule preemptionRule

func (rule PreemptsRule) CanPreempt() bool {
	return rule.FromPods != nil && rule.ToPods != nil &&
		!Nothing(rule.FromPods) && !Nothing(rule.ToPods)
}

type PreemptedByRule preemptionRule

func (rule PreemptedByRule) CanBePreempted() bool {
	return rule.FromPods != nil && rule.ToPods != nil &&
		!Nothing(rule.FromPods) && !Nothing(rule.ToPods)
}

func makePreemptionRuleFromSpecRule(rule schedv1.PreemptionRule) (preemptionRule, error) {
	var errs error

	fromPods, err := LabelSelectorAsMatcherOrNothing(rule.FromPods)
	if err != nil {
		errs = errors.Join(errs, err)
	}

	toPods, err := LabelSelectorAsMatcherOrNothing(rule.ToPods)
	if err != nil {
		errs = errors.Join(errs, err)
	}

	return preemptionRule{
		FromPods: fromPods,
		ToPods:   toPods,
	}, errs
}

type preemptionRule struct {
	FromPods LabelMatcher
	ToPods   LabelMatcher
}
