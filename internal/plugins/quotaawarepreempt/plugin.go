package quotaawarepreempt

import (
	"context"
	"fmt"
	"sync"

	configv1 "github.com/kaschnit/kaschnit-scheduler/apis/config/v1"
	"github.com/kaschnit/kaschnit-scheduler/apis/scheduling"
	schedclients "github.com/kaschnit/kaschnit-scheduler/client/clientset/scheduling"
	schedinformers "github.com/kaschnit/kaschnit-scheduler/client/informers/externalversions"
	"github.com/kaschnit/kaschnit-scheduler/internal/alloc"
	"github.com/kaschnit/kaschnit-scheduler/internal/podutil"
	"github.com/kaschnit/kaschnit-scheduler/internal/queue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

// PluginName is the name of the scheduling plugin.
const PluginName = "QuotaAwarePreemption"

// Signer names.
const (
	// QueueSignerName is the name of the [fwk.SignFragment] key for the pod's queue.
	QueueSignerName = "v1.Pod.Labels[" + scheduling.LabelKeyQueue + "]"
)

func Register(registry schedruntime.Registry) error {
	return registry.Register(PluginName, PluginFactory)
}

func WithPlugin() app.Option {
	return app.WithPlugin(PluginName, PluginFactory)
}

func PluginFactory(ctx context.Context, configuration runtime.Object, fh fwk.Handle) (fwk.Plugin, error) {
	logger := klog.FromContext(ctx).WithValues("plugin", PluginName)

	fts := feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)

	logger.Info("Starting plugin",
		"features", fts)

	factory := schedruntime.FactoryAdapter(fts, NewPlugin)
	return factory(ctx, configuration, fh)
}

// Plugin is a kube-scheduler framework plugin for quota-aware preemption.
type Plugin struct {
	sync.RWMutex
	queueMgr        *queue.Manager
	logger          klog.Logger
	fh              fwk.Handle
	fts             feature.Features
	preemptExecutor *preemption.Executor
	args            configv1.QuotaAwarePreemptionArgs
}

// Validate plugin implementation so multipoint configuration works as expected.
var (
	_ fwk.PreEnqueuePlugin    = (*Plugin)(nil)
	_ fwk.PreFilterPlugin     = (*Plugin)(nil)
	_ fwk.PreFilterExtensions = (*Plugin)(nil)
	_ fwk.PostFilterPlugin    = (*Plugin)(nil)
	_ fwk.ReservePlugin       = (*Plugin)(nil)
	_ fwk.EnqueueExtensions   = (*Plugin)(nil)
	_ fwk.SignPlugin          = (*Plugin)(nil)
)

// NewPlugin initializes a new [Plugin] and returns it.
func NewPlugin(ctx context.Context, rawArgs runtime.Object, fh fwk.Handle, fts feature.Features) (fwk.Plugin, error) {
	logger := klog.FromContext(ctx).WithValues("plugin", PluginName)

	logger.Info("Parsing args for plugin")

	var args configv1.QuotaAwarePreemptionArgs
	if err := schedruntime.DecodeInto(rawArgs, &args); err != nil {
		return nil, err
	}
	configv1.SetDefaults_QuotaAwarePreemptionArgs(&args)

	logger.Info("Got args for plugin",
		"args", args)

	logger.Info("Setting up queue manager for plugin")
	queueMgr := queue.NewManager()

	logger.Info("Setting up queue synchronizer for plugin")
	schedClientset, err := schedclients.NewForConfig(fh.KubeConfig())
	if err != nil {
		return nil, err
	}

	schedInformerFactory := schedinformers.NewSharedInformerFactory(schedClientset, 0)

	if _, err := queue.NewSynchronizer(
		ctx,
		queueMgr,
		fh.SharedInformerFactory(),
		schedInformerFactory,
	); err != nil {
		return nil, err
	}

	logger.Info("Setting up queue status controller for plugin")
	leCfg := args.StatusController.LeaderElection
	statusController, err := queue.NewStatusController(
		ctx,
		queue.StatusControllerConfig{
			LeaderElection: queue.StatusLeaderElectionConfig{
				Enabled:        leCfg.LeaderElect != nil && *leCfg.LeaderElect,
				LeaseName:      leCfg.ResourceName,
				LeaseNamespace: leCfg.ResourceNamespace,
				LeaseDuration:  leCfg.LeaseDuration.Duration,
				RenewDeadline:  leCfg.RenewDeadline.Duration,
				RetryPeriod:    leCfg.RetryPeriod.Duration,
			},
		},
		fh.SharedInformerFactory(),
		schedInformerFactory,
		schedClientset.SchedulingV1().Queues(),
		fh.ClientSet().CoordinationV1(),
	)
	if err != nil {
		return nil, err
	}

	go statusController.Run(ctx)

	logger.Info("Initialized plugin")
	return &Plugin{
		queueMgr:        queueMgr,
		logger:          logger,
		fh:              fh,
		fts:             fts,
		preemptExecutor: preemption.NewExecutor(fh, fts),
		args:            args,
	}, nil
}

// Name returns name of the plugin.
func (plugin *Plugin) Name() string {
	return PluginName
}

// SignPod implements [framework.SignPlugin].
func (plugin *Plugin) SignPod(_ context.Context, pod *corev1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return []fwk.SignFragment{{
		Key:   QueueSignerName,
		Value: podutil.GetQueueName(pod),
	}}, nil
}

// PreEnqueue implements [framework.PreEnqueuePlugin].
func (plugin *Plugin) PreEnqueue(ctx context.Context, pod *corev1.Pod) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PreEnqueue",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PreEnqueue")

	// When async preemption is not enabled, no need to gate pods that are preempting because
	// a sync preemption cycle doesn't complete until preemption completes.
	if !plugin.fts.EnableAsyncPreemption {
		return nil
	}

	// If the pod is running preemption, gate from enqueue so it doesn't run preemption again.
	if plugin.preemptExecutor.IsPodRunningPreemption(pod.GetUID()) {
		logger.Info("Pod is already preempting, gating until completed")
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "waiting for the preemption for this pod to be finished")
	}

	return nil
}

// PreFilter implements [framework.PreFilterPlugin].
func (plugin *Plugin) PreFilter(
	ctx context.Context,
	state fwk.CycleState,
	pod *corev1.Pod,
	nodes []fwk.NodeInfo,
) (*fwk.PreFilterResult, *fwk.Status) {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PreFilter",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PreFilter")

	queueName := podutil.GetQueueName(pod)
	if queueName == "" {
		// Still write an empty snapshot so PostFilter (vanilla preemption) can read CycleState.
		writeQueueSnapshot(state, newQueueSnapshotState(nil))
		return nil, fwk.NewStatus(fwk.Success)
	}

	requestedRes := alloc.FromPodReq(pod)
	qSnapshot := newQueueSnapshotState(plugin.queueMgr)
	// Defer because below code may modify the snapshot's queueMgr.
	// Ensure we wait to write the state until we have made all modifications.
	defer writeQueueSnapshot(state, qSnapshot)

	podQ := qSnapshot.QueueMgr.GetByName(queueName)
	if podQ == nil {
		logger.Info("Pod references non-existent queue", "queue", queueName)
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable,
			fmt.Sprintf("Not eligible for scheduling because queue %q does not exist", queueName))
	}

	nodeList, err := plugin.fh.SnapshotSharedLister().NodeInfos().List()
	if err != nil {
		return nil, fwk.NewStatus(fwk.Error, fmt.Sprintf("Error getting the node list: %v", err))
	}

	// Count pods with a nominated node against the quota, since they have effectively reserved some
	// space on a target node. Only count pods that are subject to the same quota and are same or
	// higher priority, since these are effectively "ahead" of the current pod behing evaluated.
	for _, node := range nodeList {
		nominatedPods := plugin.fh.NominatedPodsForNode(node.Node().Name)
		for _, nomPodInfo := range nominatedPods {
			if nomPodInfo.GetPod().GetUID() == pod.GetUID() {
				// Don't count this pod to avoid double-counting.
				continue
			}
			if corev1helpers.PodPriority(nomPodInfo.GetPod()) < corev1helpers.PodPriority(pod) {
				// Lower priority, don't count against quota.
				continue
			}

			nomQ := qSnapshot.QueueMgr.Get(nomPodInfo.GetPod())
			if nomQ == nil || nomQ.Name() != podQ.Name() {
				// Not assigned to a queue (meaning it's not subject to any quota) or it's
				// not assigned to the same queue. In either case, it's not subject to the
				// same quota as pod.
				continue
			}

			// Count towards the quota.
			podQ.Quota().AddPodIfNotPresent(nomPodInfo.GetPod())
		}
	}

	// If the pod has a nominated node for preemption, we must re-compute the quota for this
	// pod's queue to ensure that quota snapshot is in sync with the state of the cycle snapshot.
	// Quota is normally updated async by informer, so may be inconsistent.
	//
	// If we don't recompute this, we may return Unschedulable even if the preemptor's victim
	// has already terminated. This will lead to preemption possibly running again, since the
	// scheduler skips Filter and goes straight to PostFilter if PreFilter fails. In the preemption
	// logic of PostFilter, we perform preemption again if the nominated node appears "stale" (has
	// no terminating victims).
	logger = logger.WithValues(
		"used", podQ.Quota().Used(),
		"max", podQ.Quota().Max(),
		"requestedRes", requestedRes)
	if podQ.Quota().WouldPutOverMax(requestedRes) {
		logger.Info("Pod does not fit in quota")

		return nil, fwk.NewStatus(fwk.Unschedulable,
			fmt.Sprintf("Not eligible for scheduling because queue %s exceeds quota (quota=%s, requested=%s)",
				podQ.Name(), podQ.Quota(), requestedRes))
	}

	return nil, fwk.NewStatus(fwk.Success, "")
}

// PreFilterExtensions implements [framework.PreFilterPlugin].
func (plugin *Plugin) PreFilterExtensions() fwk.PreFilterExtensions {
	return plugin
}

// PostFilter implements [framework.PostFilterPlugin].
func (plugin *Plugin) PostFilter(
	ctx context.Context,
	state fwk.CycleState,
	pod *corev1.Pod,
	m fwk.NodeToStatusReader,
) (*fwk.PostFilterResult, *fwk.Status) {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "PostFilter",
		"pod", klog.KObj(pod))
	logger.V(5).Info("Running PostFilter")

	defer metrics.PreemptionAttempts.Inc()

	evaluator := preemption.NewEvaluator(
		plugin.Name(),
		plugin.fh,
		&preemptor{
			logger:     plugin.logger,
			fh:         plugin.fh,
			cycleState: state,
			cfg:        plugin.args.Preemption,
		},
		plugin.preemptExecutor,
	)

	result, status := evaluator.Preempt(ctx, state, pod, m)
	logger.Info("Got preemption result for pod",
		"result", result,
		"status", status)

	return result, status
}

// AddPod implements [framework.PreFilterExtensions].
func (plugin *Plugin) AddPod(
	ctx context.Context,
	state fwk.CycleState,
	podToSchedule *corev1.Pod,
	podInfoToAdd fwk.PodInfo,
	nodeInfo fwk.NodeInfo,
) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "AddPod",
		"podToSchedule", klog.KObj(podToSchedule),
		"podToAdd", klog.KObj(podInfoToAdd.GetPod()))
	logger.V(5).Info("Running AddPod")

	quotaSnapshot, err := readQueueSnapshot(state)
	if err != nil {
		logger.Error(err, "Failed to read quotaSnapshotState from cycleState")
		return fwk.NewStatus(fwk.Error, err.Error())
	}

	if err := quotaSnapshot.QueueMgr.AddPodIfNotPresent(podInfoToAdd.GetPod()); err != nil {
		logger.Error(err, "Failed to add Pod to its associated quota usage")
	}

	return fwk.NewStatus(fwk.Success, "")
}

// RemovePod implements [framework.PreFilterExtensions].
func (plugin *Plugin) RemovePod(
	ctx context.Context,
	state fwk.CycleState,
	podToSchedule *corev1.Pod,
	podInfoToRemove fwk.PodInfo,
	nodeInfo fwk.NodeInfo,
) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "RemovePod",
		"podToSchedule", klog.KObj(podToSchedule),
		"podToRemove", klog.KObj(podInfoToRemove.GetPod()))
	logger.V(5).Info("Running RemovePod")

	quotaSnapshot, err := readQueueSnapshot(state)
	if err != nil {
		logger.Error(err, "Failed to read quotaSnapshotState from cycleState")
		return fwk.NewStatus(fwk.Error, err.Error())
	}

	if err := quotaSnapshot.QueueMgr.DeletePodIfPresent(podInfoToRemove.GetPod()); err != nil {
		logger.Error(err, "Failed to delete Pod from its associated quota usage")
	}

	return fwk.NewStatus(fwk.Success, "")
}

// Reserve implements [framework.ReservePlugin].
func (plugin *Plugin) Reserve(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, nodeName string) *fwk.Status {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "Reserve",
		"pod", klog.KObj(pod))

	if err := plugin.queueMgr.AddPodIfNotPresent(pod); err != nil {
		logger.Error(err, "Failed to add Pod to its associated queue quota")
		return fwk.NewStatus(fwk.Error, err.Error())
	}

	return fwk.NewStatus(fwk.Success, "")
}

// Unreserve implements [framework.ReservePlugin].
func (plugin *Plugin) Unreserve(ctx context.Context, state fwk.CycleState, pod *corev1.Pod, nodeName string) {
	logger := klog.FromContext(klog.NewContext(ctx, plugin.logger)).WithValues(
		"extensionPoint", "Unreserve",
		"pod", klog.KObj(pod))

	if err := plugin.queueMgr.DeletePodIfPresent(pod); err != nil {
		logger.Error(err, "Failed to remove Pod from its associated queue quota", "pod", klog.KObj(pod))
	}
}
