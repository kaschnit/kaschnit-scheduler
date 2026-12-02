//go:build unit

package workloadordersort_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/kaschnit/qsched/internal/plugins/workloadordersort"
	"github.com/kaschnit/qsched/internal/testutil/kubetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	configv1 "k8s.io/kube-scheduler/config/v1"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	fwkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
	"k8s.io/kubernetes/pkg/scheduler/profile"
	"sigs.k8s.io/yaml"
)

func renderChartSchedulerConfig(t *testing.T, values string) (configv1.KubeSchedulerConfiguration, map[string]any) {
	t.Helper()

	args := []string{
		"tool", "helm.sh/helm/v4/cmd/helm", "template", "qsched",
		"../../../charts/qsched", "--namespace", "qsched",
		"--show-only", "templates/scheduler-config.yaml",
	}
	if values != "" {
		valuesPath := filepath.Join(t.TempDir(), "values.yaml")
		require.NoError(t, os.WriteFile(valuesPath, []byte(values), 0o600))
		args = append(args, "--values", valuesPath)
	}
	output, err := exec.CommandContext(t.Context(), "go", args...).CombinedOutput()
	require.NoError(t, err, "%s", output)

	var configMap struct {
		Data map[string]string `json:"data"`
	}
	require.NoError(t, yaml.Unmarshal(output, &configMap))
	var chartConfig configv1.KubeSchedulerConfiguration
	require.NoError(t, yaml.Unmarshal([]byte(configMap.Data["scheduler-config.yaml"]), &chartConfig))
	var fields map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(configMap.Data["scheduler-config.yaml"]), &fields))
	return chartConfig, fields
}

func TestChartBackoffConfiguration(t *testing.T) {
	tests := []struct {
		name             string
		values           string
		wantInitial      *int64
		wantMax          *int64
		effectiveInitial int64
		effectiveMax     int64
	}{
		{
			name:             "defaults are omitted",
			effectiveInitial: 1,
			effectiveMax:     10,
		},
		{
			name: "both values configured",
			values: `
scheduler:
  podInitialBackoffSeconds: 2
  podMaxBackoffSeconds: 5
`,
			wantInitial:      new(int64(2)),
			wantMax:          new(int64(5)),
			effectiveInitial: 2,
			effectiveMax:     5,
		},
		{
			name: "only maximum configured",
			values: `
scheduler:
  podInitialBackoffSeconds: null
  podMaxBackoffSeconds: 1
`,
			wantMax:          new(int64(1)),
			effectiveInitial: 1,
			effectiveMax:     1,
		},
		{
			name: "only initial configured",
			values: `
scheduler:
  podInitialBackoffSeconds: 2
  podMaxBackoffSeconds: null
`,
			wantInitial:      new(int64(2)),
			effectiveInitial: 2,
			effectiveMax:     10,
		},
		{
			name: "explicit zero is not omitted",
			values: `
scheduler:
  podInitialBackoffSeconds: 0
  podMaxBackoffSeconds: 0
`,
			wantInitial: new(int64(0)),
			wantMax:     new(int64(0)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, fields := renderChartSchedulerConfig(t, tt.values)
			assert.Equal(t, tt.wantInitial, config.PodInitialBackoffSeconds)
			assert.Equal(t, tt.wantMax, config.PodMaxBackoffSeconds)
			if tt.wantInitial == nil {
				assert.NotContains(t, fields, "podInitialBackoffSeconds")
			} else {
				assert.Contains(t, fields, "podInitialBackoffSeconds")
			}
			if tt.wantMax == nil {
				assert.NotContains(t, fields, "podMaxBackoffSeconds")
			} else {
				assert.Contains(t, fields, "podMaxBackoffSeconds")
			}

			effective, err := kubetest.ToConfigAPIWithDefaults(config)
			require.NoError(t, err)
			assert.Equal(t, tt.effectiveInitial, effective.PodInitialBackoffSeconds)
			assert.Equal(t, tt.effectiveMax, effective.PodMaxBackoffSeconds)
		})
	}
}

func TestChartQueueSortProfiles(t *testing.T) {
	tests := []struct {
		name         string
		values       string
		wantSort     string
		wantProfiles int
		wantErr      string
	}{
		{
			name:         "default profile",
			wantSort:     workloadordersort.PluginName,
			wantProfiles: 1,
		},
		{
			name: "opt out",
			values: `
scheduler:
  profiles:
    qsched:
      plugins:
        multiPoint:
          enabled:
          - name: QuotaAwarePreemption
          disabled:
          - name: DefaultPreemption
`,
			wantSort:     queuesort.Name,
			wantProfiles: 1,
		},
		{
			name: "multiple matching profiles",
			values: `
scheduler:
  profiles:
    another:
      plugins:
        multiPoint:
          enabled:
          - name: WorkloadOrderSort
          disabled:
          - name: PrioritySort
`,
			wantSort:     workloadordersort.PluginName,
			wantProfiles: 2,
		},
		{
			name: "multiple profiles opt out",
			values: `
scheduler:
  profiles:
    qsched:
      plugins:
        multiPoint:
          enabled:
          - name: QuotaAwarePreemption
          disabled:
          - name: DefaultPreemption
    another:
      plugins: {}
`,
			wantSort:     queuesort.Name,
			wantProfiles: 2,
		},
		{
			name: "multiple profiles with different queue sorts",
			values: `
scheduler:
  profiles:
    another:
      plugins: {}
`,
			wantErr: "different queue sort plugins",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chartConfig, _ := renderChartSchedulerConfig(t, tt.values)

			// Exercise the rendered queue-sort configuration with the default binder,
			// without starting unrelated scheduling plugins.
			apiConfig, err := kubetest.ToConfigAPIWithDefaults(chartConfig)
			require.NoError(t, err)
			for i := range apiConfig.Profiles {
				plugins := apiConfig.Profiles[i].Plugins
				multiPoint := plugins.MultiPoint.Enabled[:0]
				for _, plugin := range plugins.MultiPoint.Enabled {
					if plugin.Name == workloadordersort.PluginName || plugin.Name == queuesort.Name || plugin.Name == defaultbinder.Name {
						multiPoint = append(multiPoint, plugin)
					}
				}
				plugins.MultiPoint.Enabled = multiPoint
				apiConfig.Profiles[i].PluginConfig = nil
			}

			metrics.Register()
			registry := fwkruntime.Registry{
				queuesort.Name:     queuesort.New,
				defaultbinder.Name: defaultbinder.New,
			}
			require.NoError(t, workloadordersort.Register(registry))
			factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
			profiles, err := profile.NewMap(t.Context(), apiConfig.Profiles, registry,
				func(string) events.EventRecorderLogger { return events.NewFakeRecorder(10) },
				fwkruntime.WithInformerFactory(factory))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, profiles.Close()) })
			require.Len(t, profiles, tt.wantProfiles)
			for _, framework := range profiles {
				require.Len(t, framework.ListPlugins().QueueSort.Enabled, 1)
				assert.Equal(t, tt.wantSort, framework.ListPlugins().QueueSort.Enabled[0].Name)
			}
		})
	}
}

func TestChartWorkloadOrderSortPluginConfig(t *testing.T) {
	chartConfig, _ := renderChartSchedulerConfig(t, `
scheduler:
  profiles:
    qsched:
      pluginConfig:
        workloadOrderSort:
          args:
            preFilterActivate:
              enabled: false
              maxPodsToActivate: 4
`)
	apiConfig, err := kubetest.ToConfigAPIWithDefaults(chartConfig)
	require.NoError(t, err)
	require.Len(t, apiConfig.Profiles, 1)

	profileCfg := apiConfig.Profiles[0]
	var multiPointNames []string
	for _, p := range profileCfg.Plugins.MultiPoint.Enabled {
		multiPointNames = append(multiPointNames, p.Name)
	}
	assert.Contains(t, multiPointNames, workloadordersort.PluginName)

	var foundArgs bool
	for _, pc := range profileCfg.PluginConfig {
		if pc.Name == workloadordersort.PluginName {
			foundArgs = true
			require.NotNil(t, pc.Args)
		}
	}
	assert.True(t, foundArgs, "expected WorkloadOrderSort PluginConfig entry")
}
