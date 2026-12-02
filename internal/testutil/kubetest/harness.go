package kubetest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	configv1 "github.com/kaschnit/qsched/apis/config/v1"
	schedulingclient "github.com/kaschnit/qsched/client/clientset/scheduling"
	"github.com/kaschnit/qsched/internal/plugins/quotaawarepreempt"
	"github.com/kaschnit/qsched/internal/plugins/workloadordersort"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	componentbaseconfigv1alpha1 "k8s.io/component-base/config/v1alpha1"
	"k8s.io/klog/v2"
	kubeschedcfgv1 "k8s.io/kube-scheduler/config/v1"
	"k8s.io/kubernetes/pkg/scheduler"
	kubeschedcfgapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	kubeschedq "k8s.io/kubernetes/pkg/scheduler/backend/queue"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultpreemption"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	fwkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// SchedulerName is a constant scheduler name to use across tests for uniformity.
// This allows writing helper functions to build pods and the scheduler without wiring
// through the scheduler name to be used. The name itself does not really matter; its
// purpose is just to match up a pod to a scheduling profile.
const SchedulerName = "qsched"

// Harness manages an isolated test namespace, an in-process kube-scheduler instance,
// and resource helpers for a single test case against a shared [Cluster].
type Harness struct {
	Namespace string
	Scheduler *scheduler.Scheduler

	k8sClient          *kubernetes.Clientset
	schedulingClient   *schedulingclient.Clientset
	informerFactory    informers.SharedInformerFactory
	dynInformerFactory dynamicinformer.DynamicSharedInformerFactory
	closeQueueOnce     sync.Once
}

// HarnessOption customizes the scheduler configuration for a [Harness].
type HarnessOption func(*harnessConfig)

type harnessConfig struct {
	workloadOrderSortArgs *configv1.WorkloadOrderSortArgs
}

// WithWorkloadOrderSortArgs overrides the WorkloadOrderSort plugin args on the harness scheduler profile.
func WithWorkloadOrderSortArgs(args configv1.WorkloadOrderSortArgs) HarnessOption {
	return func(cfg *harnessConfig) {
		cfg.workloadOrderSortArgs = new(args)
	}
}

// NewHarness creates an isolated [Harness] against cluster and registers cleanup with tb.Cleanup.
func NewHarness(tb testing.TB, cluster *Cluster, opts ...HarnessOption) *Harness {
	tb.Helper()

	var cfg harnessConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	ctx, cancel := context.WithCancel(tb.Context())
	restCfg := cluster.RESTConfig()

	k8sClient, err := kubernetes.NewForConfig(restCfg)
	require.NoError(tb, err, "failed to create kubernetes clientset")

	dynClient, err := dynamic.NewForConfig(restCfg)
	require.NoError(tb, err, "failed to create dynamic client")

	schedulingClient, err := schedulingclient.NewForConfig(restCfg)
	require.NoError(tb, err, "failed to create scheduling clientset")

	infFactory := scheduler.NewInformerFactory(k8sClient, 0, nil)
	dynInfFactory := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 0)

	kubeScheduler, err := newKubeScheduler(ctx, restCfg, k8sClient, infFactory, dynInfFactory, cfg)
	require.NoError(tb, err, "failed to create kube-scheduler")

	// Start informers after scheduler.New so all plugin-registered informers (including
	// dynamic CRD informers from EventsToRegister) are started.
	infFactory.Start(ctx.Done())
	dynInfFactory.Start(ctx.Done())
	dynInfFactory.WaitForCacheSync(ctx.Done())

	kubeScheduler.SchedulingQueue.Run(klog.FromContext(ctx))

	nsName := "test-" + string(uuid.NewUUID())
	_, err = k8sClient.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		Name: nsName,
	}, metav1.CreateOptions{})
	require.NoError(tb, err, "failed to create test namespace")

	// Ensure the default ServiceAccount exists before tests create pods (avoids racing
	// kube-controller-manager's serviceaccount controller on fresh namespaces).
	_, err = k8sClient.CoreV1().ServiceAccounts(nsName).Create(ctx, &corev1.ServiceAccount{
		Name:      "default",
		Namespace: nsName,
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(tb, err, "failed to create default serviceaccount")
	}

	h := &Harness{
		Namespace:          nsName,
		Scheduler:          kubeScheduler,
		k8sClient:          k8sClient,
		schedulingClient:   schedulingClient,
		informerFactory:    infFactory,
		dynInformerFactory: dynInfFactory,
	}

	tb.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()

		err := h.cleanUp(cleanupCtx)
		h.CloseSchedulingQueue()
		cancel()
		if h.informerFactory != nil {
			h.informerFactory.Shutdown()
		}
		if h.dynInformerFactory != nil {
			h.dynInformerFactory.Shutdown()
		}
		require.NoError(tb, err, "failed to clean up test harness")
	})

	return h
}

// ScheduleOne runs a single scheduling cycle.
func (h *Harness) ScheduleOne(tb testing.TB) {
	tb.Helper()
	h.Scheduler.ScheduleOne(tb.Context())
}

// CloseSchedulingQueue closes the scheduling queue, allowing waiting pop operations to exit.
func (h *Harness) CloseSchedulingQueue() {
	h.closeQueueOnce.Do(h.Scheduler.SchedulingQueue.Close)
}

// K8sClient returns the underlying Kubernetes clientset for advanced subresource operations.
func (h *Harness) K8sClient() *kubernetes.Clientset {
	return h.k8sClient
}

func (h *Harness) cleanUp(ctx context.Context) error {
	return errors.Join(
		h.deleteAllPods(ctx),
		h.deleteAllQueues(ctx),
		h.deleteAllPriorityClasses(ctx),
		h.deleteAllNodesWait(ctx),
		h.k8sClient.CoreV1().Namespaces().Delete(ctx, h.Namespace, metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(0)),
			PropagationPolicy:  new(metav1.DeletePropagationBackground),
		}),
	)
}

func newKubeScheduler(
	ctx context.Context,
	k8sConfig *rest.Config,
	k8sClient *kubernetes.Clientset,
	infFactory informers.SharedInformerFactory,
	dynInfFactory dynamicinformer.DynamicSharedInformerFactory,
	cfg harnessConfig,
) (*scheduler.Scheduler, error) {
	kubeSchedulerConfig, err := newKubeSchedulerConfig(cfg)
	if err != nil {
		return nil, err
	}

	pluginRegistry, err := newPluginRegistry()
	if err != nil {
		return nil, err
	}

	return scheduler.New(
		ctx,
		k8sClient,
		infFactory,
		dynInfFactory,
		events.NewEventBroadcasterAdapterWithContext(ctx, k8sClient).NewRecorder,
		scheduler.WithComponentConfigVersion("kubescheduler.config.k8s.io/v1"),
		scheduler.WithKubeConfig(k8sConfig),
		scheduler.WithFrameworkOutOfTreeRegistry(pluginRegistry),
		scheduler.WithProfiles(kubeSchedulerConfig.Profiles...),
		scheduler.WithPercentageOfNodesToScore(kubeSchedulerConfig.PercentageOfNodesToScore),
		scheduler.WithPodMaxBackoffSeconds(kubeSchedulerConfig.PodMaxBackoffSeconds),
		scheduler.WithPodInitialBackoffSeconds(kubeSchedulerConfig.PodInitialBackoffSeconds),
		scheduler.WithPodMaxInUnschedulablePodsDuration(kubeschedq.DefaultPodMaxInUnschedulablePodsDuration),
		scheduler.WithParallelism(kubeSchedulerConfig.Parallelism),
	)
}

func newKubeSchedulerConfig(cfg harnessConfig) (kubeschedcfgapi.KubeSchedulerConfiguration, error) {
	qapConfig, err := marshalPluginConfig(quotaawarepreempt.PluginName, &configv1.QuotaAwarePreemptionArgs{
		StatusController: configv1.StatusControllerConfig{
			LeaderElection: componentbaseconfigv1alpha1.LeaderElectionConfiguration{
				LeaderElect: new(false),
			},
		},
	})
	if err != nil {
		return kubeschedcfgapi.KubeSchedulerConfiguration{}, err
	}

	pluginConfigs := []kubeschedcfgv1.PluginConfig{qapConfig}
	if cfg.workloadOrderSortArgs != nil {
		wosConfig, err := marshalPluginConfig(workloadordersort.PluginName, cfg.workloadOrderSortArgs)
		if err != nil {
			return kubeschedcfgapi.KubeSchedulerConfiguration{}, err
		}
		pluginConfigs = append(pluginConfigs, wosConfig)
	}

	return ToConfigAPIWithDefaults(kubeschedcfgv1.KubeSchedulerConfiguration{
		APIVersion: kubeschedcfgv1.SchemeGroupVersion.String(),
		Kind:       KubeSchedulerConfigurationKind,
		Profiles: []kubeschedcfgv1.KubeSchedulerProfile{
			{
				SchedulerName: new(SchedulerName),
				Plugins: &kubeschedcfgv1.Plugins{
					MultiPoint: kubeschedcfgv1.PluginSet{
						Enabled: []kubeschedcfgv1.Plugin{
							{Name: workloadordersort.PluginName},
							{Name: quotaawarepreempt.PluginName},
						},
						Disabled: []kubeschedcfgv1.Plugin{
							{Name: queuesort.Name},
							{Name: defaultpreemption.Name},
						},
					},
				},
				PluginConfig: pluginConfigs,
			},
		},
	})
}

func marshalPluginConfig(name string, args any) (kubeschedcfgv1.PluginConfig, error) {
	raw, err := json.Marshal(args)
	if err != nil {
		return kubeschedcfgv1.PluginConfig{}, err
	}
	return kubeschedcfgv1.PluginConfig{
		Name: name,
		Args: runtime.RawExtension{Raw: raw},
	}, nil
}

func newPluginRegistry() (fwkruntime.Registry, error) {
	pluginRegistry := make(fwkruntime.Registry)

	if err := quotaawarepreempt.Register(pluginRegistry); err != nil {
		return pluginRegistry, err
	}
	if err := workloadordersort.Register(pluginRegistry); err != nil {
		return pluginRegistry, err
	}

	return pluginRegistry, nil
}
