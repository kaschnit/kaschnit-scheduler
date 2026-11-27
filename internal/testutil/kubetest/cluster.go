package kubetest

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcwait "github.com/testcontainers/testcontainers-go/wait"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"
)

// DefaultKWOKClusterImage is the all-in-one KWOK cluster image (etcd + apiserver + controller-manager + kwok).
const DefaultKWOKClusterImage = "registry.k8s.io/kwok/cluster:v0.8.0-k8s.v1.36.1"

// Cluster represents a running containerized KWOK Kubernetes cluster.
type Cluster struct {
	container testcontainers.Container
	restCfg   *rest.Config
}

// StartCluster starts a containerized KWOK cluster via testcontainers, installs the scheduler CRDs,
// and registers automatic container cleanup with t.Cleanup.
func StartCluster(t *testing.T) *Cluster {
	t.Helper()

	ctx := t.Context()

	ctr, err := testcontainers.Run(
		ctx,
		DefaultKWOKClusterImage,
		testcontainers.WithExposedPorts("8080/tcp"),
		testcontainers.WithWaitStrategy(
			tcwait.ForHTTP("/readyz").
				WithPort("8080/tcp").
				WithStartupTimeout(60*time.Second),
		),
	)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "failed to start KWOK cluster container")

	endpoint, err := ctr.PortEndpoint(ctx, "8080/tcp", "http")
	require.NoError(t, err, "failed to resolve KWOK cluster API endpoint")

	restCfg := &rest.Config{
		Host:  endpoint,
		QPS:   100,
		Burst: 200,
	}

	installCRDs(t, ctx, restCfg)

	return &Cluster{
		container: ctr,
		restCfg:   restCfg,
	}
}

// RESTConfig returns a copy of the cluster's Kubernetes client REST config.
func (c *Cluster) RESTConfig() *rest.Config {
	return rest.CopyConfig(c.restCfg)
}

func installCRDs(t *testing.T, ctx context.Context, restCfg *rest.Config) {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok, "failed to locate repository root")

	rootDir := filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(thisFile))))
	crdPath := filepath.Join(rootDir, "charts", "kaschnit-scheduler", "templates", "scheduling.kaschnit.github.io_queues.yaml")

	rawYAML, err := os.ReadFile(crdPath)
	require.NoError(t, err, "failed to read Queue CRD manifest")

	var crd apiextensionsv1.CustomResourceDefinition
	err = yaml.Unmarshal(rawYAML, &crd)
	require.NoError(t, err, "failed to unmarshal Queue CRD manifest")

	extClient, err := apiextensionsclient.NewForConfig(restCfg)
	require.NoError(t, err, "failed to create apiextensions clientset")

	_, err = extClient.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &crd, metav1.CreateOptions{})
	require.NoError(t, err, "failed to create Queue CRD")

	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 15*time.Second, true,
		func(ctx context.Context) (bool, error) {
			got, err := extClient.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crd.Name, metav1.GetOptions{})
			if err != nil {
				return false, fmt.Errorf("getting CRD %s: %w", crd.Name, err)
			}
			for _, cond := range got.Status.Conditions {
				if cond.Type == apiextensionsv1.Established && cond.Status == apiextensionsv1.ConditionTrue {
					return true, nil
				}
			}
			return false, nil
		})
	require.NoError(t, err, "Queue CRD did not become Established")
}
