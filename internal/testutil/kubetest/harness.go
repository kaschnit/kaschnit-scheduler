package kubetest

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	schedulingclient "github.com/kaschnit/kaschnit-scheduler/client/clientset/scheduling"
	"github.com/kaschnit/kaschnit-scheduler/internal/plugins/quotaawarepreempt"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	kubeschedcfgv1 "k8s.io/kube-scheduler/config/v1"
	"k8s.io/kubernetes/pkg/scheduler"
	kubeschedcfgapi "k8s.io/kubernetes/pkg/scheduler/apis/config"
	kubeschedq "k8s.io/kubernetes/pkg/scheduler/backend/queue"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultpreemption"
	fwkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// SchedulerName is a constant scheduler name to use across tests for uniformity.
// This allows writing helper functions to build pods and the scheduler without wiring
// through the scheduler name to be used. The name itself does not really matter; its
// purpose is just to match up a pod to a scheduling profile.
const SchedulerName = "kaschnit-scheduler"

// Harness manages an isolated test namespace, an in-process kube-scheduler instance,
// and resource helpers for a single test case against a shared [Cluster].
type Harness struct {
	Namespace       string
	Scheduler       *scheduler.Scheduler
	Pods            *PodManager
	Nodes           *KWOKNodeManager
	PriorityClasses *PriorityClassManager
	Queues          *QueueManager

	k8sClient          *kubernetes.Clientset
	informerFactory    informers.SharedInformerFactory
	dynInformerFactory dynamicinformer.DynamicSharedInformerFactory
}

// NewHarness creates an isolated [Harness] against cluster and registers cleanup with t.Cleanup.
func NewHarness(t *testing.T, cluster *Cluster) *Harness {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	restCfg := cluster.RESTConfig()

	k8sClient, err := kubernetes.NewForConfig(restCfg)
	require.NoError(t, err, "failed to create kubernetes clientset")

	dynClient, err := dynamic.NewForConfig(restCfg)
	require.NoError(t, err, "failed to create dynamic client")

	schedulingClient, err := schedulingclient.NewForConfig(restCfg)
	require.NoError(t, err, "failed to create scheduling clientset")

	infFactory := scheduler.NewInformerFactory(k8sClient, 0, nil)
	infFactory.Start(ctx.Done())
	infFactory.WaitForCacheSync(ctx.Done())

	dynInfFactory := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 0)
	dynInfFactory.Start(ctx.Done())
	dynInfFactory.WaitForCacheSync(ctx.Done())

	kubeScheduler, err := newKubeScheduler(ctx, restCfg, k8sClient, infFactory, dynInfFactory)
	require.NoError(t, err, "failed to create kube-scheduler")

	nsName := "test-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	_, err = k8sClient.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		Name: nsName,
	}, metav1.CreateOptions{})
	require.NoError(t, err, "failed to create test namespace")

	h := &Harness{
		Namespace:          nsName,
		Scheduler:          kubeScheduler,
		Pods:               NewPodManager(k8sClient.CoreV1(), nsName),
		Nodes:              NewKWOKNodeManager(k8sClient.CoreV1().Nodes()),
		PriorityClasses:    NewPCManager(k8sClient.SchedulingV1().PriorityClasses()),
		Queues:             NewQueueManager(schedulingClient.SchedulingV1().Queues()),
		k8sClient:          k8sClient,
		informerFactory:    infFactory,
		dynInformerFactory: dynInfFactory,
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()

		err := h.cleanUp(cleanupCtx)
		cancel()
		if h.informerFactory != nil {
			h.informerFactory.Shutdown()
		}
		if h.dynInformerFactory != nil {
			h.dynInformerFactory.Shutdown()
		}
		require.NoError(t, err, "failed to clean up test harness")
	})

	return h
}

// ScheduleOne runs a single scheduling cycle.
func (h *Harness) ScheduleOne(t *testing.T) {
	t.Helper()
	h.Scheduler.ScheduleOne(t.Context())
}

func (h *Harness) cleanUp(ctx context.Context) error {
	return errors.Join(
		h.Pods.DeleteAll(ctx),
		h.Queues.DeleteAll(ctx),
		h.PriorityClasses.DeleteAll(ctx),
		h.Nodes.DeleteAllWait(ctx, WaitForNodesDeleteOpts{}),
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
) (*scheduler.Scheduler, error) {
	kubeSchedulerConfig, err := newKubeSchedulerConfig()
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

func newKubeSchedulerConfig() (kubeschedcfgapi.KubeSchedulerConfiguration, error) {
	return ToConfigAPIWithDefaults(kubeschedcfgv1.KubeSchedulerConfiguration{
		APIVersion: kubeschedcfgv1.SchemeGroupVersion.String(),
		Kind:       "KubeSchedulerConfiguration",
		Profiles: []kubeschedcfgv1.KubeSchedulerProfile{
			{
				SchedulerName: new(SchedulerName),
				Plugins: &kubeschedcfgv1.Plugins{
					MultiPoint: kubeschedcfgv1.PluginSet{
						Enabled: []kubeschedcfgv1.Plugin{
							{Name: quotaawarepreempt.PluginName},
						},
						Disabled: []kubeschedcfgv1.Plugin{
							{Name: defaultpreemption.Name},
						},
					},
				},
			},
		},
	})
}

func newPluginRegistry() (fwkruntime.Registry, error) {
	pluginRegistry := make(fwkruntime.Registry)

	if err := quotaawarepreempt.Register(pluginRegistry); err != nil {
		return pluginRegistry, err
	}

	return pluginRegistry, nil
}
