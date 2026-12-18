//go:build k8s_e2e

package k8s_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/client-go/util/retry"
)

const (
	appLabelKey     = "app"
	appLabelVal     = "mongo-cdc"
	deployLabelKey  = "deployment"
	blueDeployName  = "mongo-cdc-blue"
	greenDeployName = "mongo-cdc-green"
	sinkDeployName  = "event-sink"
	configMapName   = "mongo-cdc-config"
	mongoPodName    = "mongodb"
	mongoSvcName    = "mongodb"
	totalPartitions = 12
	testDBName      = "e2edb"
	testCollName    = "items"
	testGroupName   = "k8s-e2e-cg"
)

type podNodeState struct {
	PodName         string `json:"podName"`
	DeploymentRev   string `json:"deploymentRev"`
	OwnedPartitions []int  `json:"ownedPartitions"`
	OwnedCount      int    `json:"ownedCount"`
	ReceivedTotal   int64  `json:"receivedTotal"`
	MetricsReady    bool   `json:"metricsReady"`
	MetricsHealth   bool   `json:"metricsHealth"`
}

type sinkKeyRecord struct {
	LastOp        string   `json:"lastOp"`
	LastValue     string   `json:"lastValue,omitempty"`
	LastPod       string   `json:"lastPod"`
	DeploymentRev string   `json:"deploymentRev"`
	Ops           []string `json:"ops"`
	PartitionID   int      `json:"partitionId"`
	Count         int      `json:"count"`
	SawBootstrap  bool     `json:"sawBootstrap"`
}

type sinkSnapshot struct {
	Keys        map[string]sinkKeyRecord `json:"keys"`
	TotalEvents int64                    `json:"totalEvents"`
}

type convergenceSpec struct {
	wantPods       int
	wantPartitions int
	wantRevCounts  map[string]int
	forbidPods     []string
}

func envOr(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return fallback
}

func newK8sClients(t *testing.T) (*kubernetes.Clientset, *rest.Config) {
	t.Helper()
	requireCluster := strings.EqualFold(os.Getenv("K8S_REQUIRE_CLUSTER"), "true")

	kubeconfig := strings.TrimSpace(os.Getenv("KUBECONFIG"))
	if kubeconfig == "" {
		if home, err := os.UserHomeDir(); err == nil {
			kubeconfig = filepath.Join(home, ".kube", "config")
		}
	}

	restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		if requireCluster {
			t.Fatalf("load kubeconfig (%s): %v", kubeconfig, err)
		}
		t.Skipf("skipping k8s e2e test: unable to load kubeconfig (%s): %v", kubeconfig, err)
	}

	cs, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("create kubernetes clientset: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := cs.CoreV1().Namespaces().List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		if requireCluster {
			t.Fatalf("kubernetes cluster unreachable: %v", err)
		}
		t.Skipf("skipping k8s e2e test: cluster unreachable: %v", err)
	}

	return cs, restCfg
}

func createTestNamespace(t *testing.T, cs *kubernetes.Clientset) string {
	t.Helper()
	nsName := fmt.Sprintf("cdc-e2e-%d", time.Now().UnixNano()%1_000_000)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: nsName},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create namespace %s: %v", nsName, err)
	}

	t.Cleanup(func() {
		delCtx, delCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer delCancel()
		_ = cs.CoreV1().Namespaces().Delete(delCtx, nsName, metav1.DeleteOptions{})
	})

	return nsName
}

func startPodPortForward(
	t *testing.T,
	cs *kubernetes.Clientset,
	restCfg *rest.Config,
	ns, podName string,
	remotePort int,
) uint16 {
	t.Helper()

	transport, upgrader, err := spdy.RoundTripperFor(restCfg)
	if err != nil {
		t.Fatalf("create SPDY roundtripper: %v", err)
	}

	apiURL := cs.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(ns).
		Name(podName).
		SubResource("portforward").
		URL()

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, apiURL)
	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	errCh := make(chan error, 1)

	fw, err := portforward.New(dialer, []string{fmt.Sprintf("0:%d", remotePort)}, stopCh, readyCh, io.Discard, io.Discard)
	if err != nil {
		t.Fatalf("create portforwarder for %s/%s: %v", ns, podName, err)
	}

	go func() {
		errCh <- fw.ForwardPorts()
	}()

	select {
	case <-readyCh:
	case fwErr := <-errCh:
		t.Fatalf("portforward %s/%s failed: %v", ns, podName, fwErr)
	case <-time.After(30 * time.Second):
		close(stopCh)
		t.Fatalf("timed out waiting for portforward %s/%s", ns, podName)
	}

	var closing atomic.Bool
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		if fwErr := <-errCh; fwErr != nil && !closing.Load() {
			t.Logf("portforward %s/%s exited unexpectedly: %v", ns, podName, fwErr)
		}
	}()

	t.Cleanup(func() {
		closing.Store(true)
		close(stopCh)
		select {
		case <-watchDone:
		case <-time.After(2 * time.Second):
		}
	})

	ports, err := fw.GetPorts()
	if err != nil || len(ports) == 0 {
		t.Fatalf("get forwarded ports for %s/%s: %v", ns, podName, err)
	}
	return ports[0].Local
}

func isPodReady(p *corev1.Pod) bool {
	if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func deployMongoReplicaSet(
	t *testing.T,
	cs *kubernetes.Clientset,
	restCfg *rest.Config,
	ns string,
) (*mongo.Client, string) {
	t.Helper()
	mongoVersion := envOr("MONGO_VERSION", "8.0")
	mongoImage := "mongo:" + mongoVersion
	mongoLabels := map[string]string{appLabelKey: mongoPodName}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Headless service with PublishNotReadyAddresses ensures CoreDNS resolves mongodb.<ns>.svc.cluster.local immediately.
	_, err := cs.CoreV1().Services(ns).Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: mongoSvcName},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 mongoLabels,
			Ports: []corev1.ServicePort{{
				Name:       "mongo",
				Port:       27017,
				TargetPort: intstr.FromInt32(27017),
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create mongodb service: %v", err)
	}

	_, err = cs.CoreV1().Pods(ns).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   mongoPodName,
			Labels: mongoLabels,
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:            "mongodb",
				Image:           mongoImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Args:            []string{"--replSet", "rs0", "--bind_ip_all"},
				Ports:           []corev1.ContainerPort{{ContainerPort: 27017}},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(27017)},
					},
					InitialDelaySeconds: 2,
					PeriodSeconds:       2,
				},
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create mongodb pod: %v", err)
	}

	var (
		mongoReady bool
		lastStatus string
	)
	waitDeadline := time.Now().Add(180 * time.Second)
	for time.Now().Before(waitDeadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 5*time.Second)
		pod, getErr := cs.CoreV1().Pods(ns).Get(pCtx, mongoPodName, metav1.GetOptions{})
		pCancel()
		if getErr == nil {
			if isPodReady(pod) {
				mongoReady = true
				break
			}
			lastStatus = describePodStatus(pod)
		} else {
			lastStatus = getErr.Error()
		}
		time.Sleep(time.Second)
	}
	if !mongoReady {
		t.Fatalf("mongodb pod did not become ready within 180s (status=%s)", lastStatus)
	}

	localPort := startPodPortForward(t, cs, restCfg, ns, mongoPodName, 27017)
	hostURI := fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", localPort)
	client, err := mongo.Connect(options.Client().ApplyURI(hostURI))
	if err != nil {
		t.Fatalf("connect host mongo client: %v", err)
	}
	t.Cleanup(func() {
		discCtx, discCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer discCancel()
		_ = client.Disconnect(discCtx)
	})

	// Wait for MongoDB ping over port-forward.
	pingDeadline := time.Now().Add(30 * time.Second)
	for {
		pCtx, pCancel := context.WithTimeout(context.Background(), 3*time.Second)
		pingErr := client.Ping(pCtx, nil)
		pCancel()
		if pingErr == nil {
			break
		}
		if time.Now().After(pingDeadline) {
			t.Fatalf("ping mongodb via port-forward: %v", pingErr)
		}
		time.Sleep(500 * time.Millisecond)
	}

	clusterHost := fmt.Sprintf("%s.%s.svc.cluster.local:27017", mongoSvcName, ns)
	initCmd := bson.D{{
		Key: "replSetInitiate",
		Value: bson.D{
			{Key: "_id", Value: "rs0"},
			{Key: "members", Value: bson.A{
				bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: clusterHost}},
			}},
		},
	}}
	// Retry replSetInitiate briefly in case CoreDNS propagation for the headless Service lags behind pod readiness.
	initDeadline := time.Now().Add(30 * time.Second)
	var lastInitErr error
	for {
		initCtx, initCancel := context.WithTimeout(context.Background(), 10*time.Second)
		initErr := client.Database("admin").RunCommand(initCtx, initCmd).Err()
		initCancel()
		if initErr == nil {
			break
		}
		var cmdErr mongo.CommandError
		if errors.As(initErr, &cmdErr) && cmdErr.Code == 23 {
			break
		}
		lastInitErr = initErr
		if time.Now().After(initDeadline) {
			t.Fatalf("replSetInitiate failed after retries: %v", lastInitErr)
		}
		time.Sleep(time.Second)
	}

	// Wait until primary election completes.
	primaryDeadline := time.Now().Add(45 * time.Second)
	for {
		hCtx, hCancel := context.WithTimeout(context.Background(), 3*time.Second)
		var resp struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}
		hErr := client.Database("admin").RunCommand(hCtx, bson.D{{Key: "hello", Value: 1}}).Decode(&resp)
		hCancel()
		if hErr == nil && resp.IsWritablePrimary {
			break
		}
		if time.Now().After(primaryDeadline) {
			t.Fatalf("mongodb replica set did not elect primary (err=%v)", hErr)
		}
		time.Sleep(500 * time.Millisecond)
	}

	clusterURI := fmt.Sprintf("mongodb://%s/?replicaSet=rs0", clusterHost)
	t.Logf("in-cluster MongoDB %s replica set rs0 ready at %s (host port-forward 127.0.0.1:%d)",
		mongoVersion, clusterURI, localPort)
	return client, clusterURI
}

func cdcNodeImage() string {
	return envOr("K8S_CDC_IMAGE", "go-mongo-cdc-k8s-e2e:local")
}

func deployEventSink(t *testing.T, cs *kubernetes.Clientset, ns string) {
	t.Helper()
	labels := map[string]string{appLabelKey: sinkDeployName}
	replicas := int32(1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := cs.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: sinkDeployName},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "sink",
						Image:           cdcNodeImage(),
						ImagePullPolicy: corev1.PullIfNotPresent,
						Env: []corev1.EnvVar{
							{Name: "MODE", Value: "sink"},
							{Name: "SINK_PORT", Value: "8080"},
						},
						Ports: []corev1.ContainerPort{{ContainerPort: 8080}},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/healthz",
									Port: intstr.FromInt32(8080),
								},
							},
							InitialDelaySeconds: 1,
							PeriodSeconds:       1,
						},
					}},
				},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create event-sink deployment: %v", err)
	}

	_, err = cs.CoreV1().Services(ns).Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: sinkDeployName},
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Port:       8080,
				TargetPort: intstr.FromInt32(8080),
			}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create event-sink service: %v", err)
	}

	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		pCtx, pCancel := context.WithTimeout(context.Background(), 5*time.Second)
		pods, listErr := cs.CoreV1().Pods(ns).List(pCtx, metav1.ListOptions{LabelSelector: "app=" + sinkDeployName})
		pCancel()
		if listErr == nil && len(pods.Items) == 1 && isPodReady(&pods.Items[0]) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("event-sink pod did not become ready in time")
}

func createConsumerConfigMap(t *testing.T, cs *kubernetes.Clientset, ns, clusterURI string) {
	t.Helper()
	yamlCfg := fmt.Sprintf(`mongodb:
  connection:
    uri: %q
    database: %q
    collection: %q
  timeouts:
    connectTimeoutMS: 10000
    serverSelectionTimeoutMS: 10000
    pingTimeoutMS: 5000
metric:
  port: 8080
  path: /metrics
checkpoint:
  type: auto
  tokenSaveTimeout: 5s
  tokenSaveInterval: 500ms
  changeStreamSaveCount: 1
  bootstrapSaveCount: 10
  bootstrapSaveInterval: 500ms
  bootstrapQueryBatchSize: 100
  idleHeartbeatInterval: 10s
  maxIdleTime: 30s
partition:
  consumerGroup: %q
  totalPartition: %d
  heartbeatInterval: 2s
  workerTimeout: 8s
  rebalanceCheckInterval: 1s
  startupDelay: 0s
logger:
  logLevel: info
gracefulShutdownTimeout: 5s
`, clusterURI, testDBName, testCollName, testGroupName, totalPartitions)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := cs.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: configMapName},
		Data:       map[string]string{"config.yml": yamlCfg},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create consumer configmap: %v", err)
	}
}

func deployConsumerDeployment(t *testing.T, cs *kubernetes.Clientset, ns, name string, replicas int32, rev string) {
	t.Helper()
	selectorLabels := map[string]string{
		appLabelKey:    appLabelVal,
		deployLabelKey: name,
	}
	maxSurge := intstr.FromInt32(1)
	maxUnavailable := intstr.FromInt32(0)
	gracePeriod := int64(15)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := cs.AppsV1().Deployments(ns).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxSurge:       &maxSurge,
					MaxUnavailable: &maxUnavailable,
				},
			},
			Selector: &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: selectorLabels},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &gracePeriod,
					Containers: []corev1.Container{{
						Name:            "cdc-node",
						Image:           cdcNodeImage(),
						ImagePullPolicy: corev1.PullIfNotPresent,
						Env: []corev1.EnvVar{
							{Name: "MODE", Value: "consumer"},
							{Name: "CONFIG_PATH", Value: "/app/config.yml"},
							{Name: "EVENT_SINK_HOST", Value: fmt.Sprintf("%s.%s.svc.cluster.local:8080", sinkDeployName, ns)},
							{Name: "DEPLOYMENT_REV", Value: rev},
							{Name: "METRICS_PORT", Value: "8080"},
							{Name: "CONTROL_PORT", Value: "8081"},
							{
								Name: "POD_NAME",
								ValueFrom: &corev1.EnvVarSource{
									FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
								},
							},
						},
						Ports: []corev1.ContainerPort{
							{Name: "metrics", ContainerPort: 8080},
							{Name: "control", ContainerPort: 8081},
						},
						VolumeMounts: []corev1.VolumeMount{{
							Name:      "config",
							MountPath: "/app/config.yml",
							SubPath:   "config.yml",
							ReadOnly:  true,
						}},
						LivenessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/health",
									Port: intstr.FromInt32(8080),
								},
							},
							InitialDelaySeconds: 2,
							PeriodSeconds:       3,
						},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/ready",
									Port: intstr.FromInt32(8080),
								},
							},
							InitialDelaySeconds: 1,
							PeriodSeconds:       1,
						},
					}},
					Volumes: []corev1.Volume{{
						Name: "config",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: configMapName},
							},
						},
					}},
				},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create deployment %s: %v", name, err)
	}
}

func scaleDeployment(t *testing.T, cs *kubernetes.Clientset, ns, name string, replicas int32) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		scale, err := cs.AppsV1().Deployments(ns).GetScale(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		scale.Spec.Replicas = replicas
		_, err = cs.AppsV1().Deployments(ns).UpdateScale(ctx, name, scale, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("scale %s to %d: %v", name, replicas, err)
	}
}

func rolloutUpdateDeploymentRev(t *testing.T, cs *kubernetes.Clientset, ns, name, newRev string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		dep, err := cs.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		found := false
		for i := range dep.Spec.Template.Spec.Containers[0].Env {
			if dep.Spec.Template.Spec.Containers[0].Env[i].Name == "DEPLOYMENT_REV" {
				dep.Spec.Template.Spec.Containers[0].Env[i].Value = newRev
				found = true
			}
		}
		if !found {
			dep.Spec.Template.Spec.Containers[0].Env = append(
				dep.Spec.Template.Spec.Containers[0].Env,
				corev1.EnvVar{Name: "DEPLOYMENT_REV", Value: newRev},
			)
		}
		_, err = cs.AppsV1().Deployments(ns).Update(ctx, dep, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("update deployment %s rev=%s: %v", name, newRev, err)
	}
}

func describePodStatus(p *corev1.Pod) string {
	if p == nil {
		return "<nil>"
	}
	parts := []string{fmt.Sprintf("phase=%s", p.Status.Phase)}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			parts = append(parts, fmt.Sprintf("%s=Waiting(%s:%s)", cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message))
		} else if cs.State.Terminated != nil {
			parts = append(parts, fmt.Sprintf("%s=Terminated(%s:%d)", cs.Name, cs.State.Terminated.Reason, cs.State.Terminated.ExitCode))
		}
	}
	return strings.Join(parts, " ")
}

func hasMetricLine(metricsBody, wantLine string) bool {
	return slices.Contains(strings.Split(metricsBody, "\n"), wantLine)
}

func queryPodState(ctx context.Context, cs *kubernetes.Clientset, ns, podName string) (*podNodeState, error) {
	raw, err := cs.CoreV1().Pods(ns).ProxyGet("http", podName, "8081", "/state", nil).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var st podNodeState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func scrapePodMetrics(ctx context.Context, cs *kubernetes.Clientset, ns, podName string) (string, error) {
	raw, err := cs.CoreV1().Pods(ns).ProxyGet("http", podName, "8080", "/metrics", nil).DoRaw(ctx)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func querySinkEvents(ctx context.Context, cs *kubernetes.Clientset, ns string) (*sinkSnapshot, error) {
	raw, err := cs.CoreV1().Services(ns).ProxyGet("http", sinkDeployName, "8080", "/events", nil).DoRaw(ctx)
	if err != nil {
		return nil, err
	}
	var snap sinkSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func checkClusterConverged(
	ctx context.Context,
	cs *kubernetes.Clientset,
	mongoClient *mongo.Client,
	ns string,
	spec convergenceSpec,
) ([]string, string) {
	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: appLabelKey + "=" + appLabelVal,
	})
	if err != nil {
		return nil, fmt.Sprintf("list pods: %v", err)
	}
	if len(pods.Items) != spec.wantPods {
		return nil, fmt.Sprintf("pod count=%d want=%d", len(pods.Items), spec.wantPods)
	}

	db := mongoClient.Database(testDBName)
	workersCount, err := db.Collection("workers_"+testGroupName).CountDocuments(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Sprintf("count workers collection: %v", err)
	}
	if int(workersCount) != spec.wantPods {
		return nil, fmt.Sprintf("mongodb workers count=%d want=%d", workersCount, spec.wantPods)
	}

	assignCount, err := db.Collection("partition_assignments_"+testGroupName).CountDocuments(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Sprintf("count partition_assignments collection: %v", err)
	}
	if int(assignCount) != spec.wantPartitions {
		return nil, fmt.Sprintf("mongodb partition_assignments count=%d want=%d", assignCount, spec.wantPartitions)
	}

	ownerByPartition := make(map[int]string, spec.wantPartitions)
	revCounts := make(map[string]int)
	podNames := make([]string, 0, len(pods.Items))

	for i := range pods.Items {
		p := &pods.Items[i]
		if slices.Contains(spec.forbidPods, p.Name) {
			return nil, fmt.Sprintf("forbidden pod %s still present", p.Name)
		}
		if !isPodReady(p) {
			return nil, fmt.Sprintf("pod %s not ready (phase=%s deleting=%v)", p.Name, p.Status.Phase, p.DeletionTimestamp != nil)
		}

		st, sErr := queryPodState(ctx, cs, ns, p.Name)
		if sErr != nil {
			return nil, fmt.Sprintf("query /state on %s: %v", p.Name, sErr)
		}
		if !st.MetricsReady || !st.MetricsHealth {
			return nil, fmt.Sprintf("pod %s metricsReady=%v metricsHealth=%v", p.Name, st.MetricsReady, st.MetricsHealth)
		}
		minExpected := spec.wantPartitions / spec.wantPods
		maxExpected := (spec.wantPartitions + spec.wantPods - 1) / spec.wantPods
		if st.OwnedCount < minExpected || st.OwnedCount > maxExpected {
			return nil, fmt.Sprintf("pod %s owns %d partitions, want balanced [%d..%d]",
				p.Name, st.OwnedCount, minExpected, maxExpected)
		}

		for _, pid := range st.OwnedPartitions {
			if prev, dup := ownerByPartition[pid]; dup {
				return nil, fmt.Sprintf("split-brain: partition %d owned by both %s and %s", pid, prev, p.Name)
			}
			ownerByPartition[pid] = p.Name
		}

		metricsBody, mErr := scrapePodMetrics(ctx, cs, ns, p.Name)
		if mErr != nil {
			return nil, fmt.Sprintf("scrape /metrics on %s: %v", p.Name, mErr)
		}
		wantMetric := fmt.Sprintf(`go_mongo_cdc_active_partitions{collection="%s",database="%s"} %d`,
			testCollName, testDBName, st.OwnedCount)
		if !hasMetricLine(metricsBody, wantMetric) {
			return nil, fmt.Sprintf("pod %s /metrics missing exact line %q", p.Name, wantMetric)
		}

		revCounts[st.DeploymentRev]++
		podNames = append(podNames, p.Name)
	}

	if len(ownerByPartition) != spec.wantPartitions {
		return nil, fmt.Sprintf("total owned partitions=%d want=%d", len(ownerByPartition), spec.wantPartitions)
	}
	for rev, wantCnt := range spec.wantRevCounts {
		if revCounts[rev] != wantCnt {
			return nil, fmt.Sprintf("rev %q pod count=%d want=%d (all=%v)", rev, revCounts[rev], wantCnt, revCounts)
		}
	}

	slices.Sort(podNames)
	return podNames, ""
}

func dumpDiagnostics(t *testing.T, cs *kubernetes.Clientset, mongoClient *mongo.Client, ns string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pods, err := cs.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err == nil {
		for i := range pods.Items {
			p := &pods.Items[i]
			t.Logf("[diag] pod=%s status=%s ready=%v deleting=%v", p.Name, describePodStatus(p), isPodReady(p), p.DeletionTimestamp != nil)
			if p.Labels[appLabelKey] == appLabelVal {
				if st, sErr := queryPodState(ctx, cs, ns, p.Name); sErr == nil {
					t.Logf("[diag]   state=%+v", *st)
				}
			}
			tail := int64(40)
			if logs, lErr := cs.CoreV1().Pods(ns).GetLogs(p.Name, &corev1.PodLogOptions{TailLines: &tail}).DoRaw(ctx); lErr == nil {
				t.Logf("[diag]   logs(%s):\n%s", p.Name, string(logs))
			}
		}
	}

	db := mongoClient.Database(testDBName)
	for _, collName := range []string{"workers_" + testGroupName, "partition_assignments_" + testGroupName} {
		cur, cErr := db.Collection(collName).Find(ctx, bson.M{})
		if cErr != nil {
			continue
		}
		var docs []bson.M
		_ = cur.All(ctx, &docs)
		t.Logf("[diag] mongodb %s (%d): %v", collName, len(docs), docs)
	}
}

func waitForClusterConvergence(
	t *testing.T,
	cs *kubernetes.Clientset,
	mongoClient *mongo.Client,
	ns string,
	spec convergenceSpec,
	timeout time.Duration,
) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastReason := "not started"
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		pods, reason := checkClusterConverged(ctx, cs, mongoClient, ns, spec)
		cancel()
		if reason == "" {
			return pods
		}
		lastReason = reason
		time.Sleep(time.Second)
	}
	dumpDiagnostics(t, cs, mongoClient, ns)
	t.Fatalf("timed out after %s waiting for convergence (%+v): %s", timeout, spec, lastReason)
	return nil
}

func waitForSinkKeys(
	t *testing.T,
	cs *kubernetes.Clientset,
	mongoClient *mongo.Client,
	ns string,
	wantKeys []string,
	wantRev string,
	timeout time.Duration,
) *sinkSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastMissing := len(wantKeys)
	lastSample := ""
	var lastQueryErr error

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		snap, err := querySinkEvents(ctx, cs, ns)
		cancel()
		if err != nil {
			lastQueryErr = err
			time.Sleep(500 * time.Millisecond)
			continue
		}
		lastQueryErr = nil
		missing := 0
		sample := ""
		wrongRev := ""
		for _, k := range wantKeys {
			rec, ok := snap.Keys[k]
			if !ok {
				missing++
				if sample == "" {
					sample = k
				}
				continue
			}
			if wantRev != "" && rec.DeploymentRev != wantRev {
				wrongRev = fmt.Sprintf("key=%s gotRev=%q wantRev=%q", k, rec.DeploymentRev, wantRev)
			}
		}
		if missing == 0 && wrongRev == "" {
			return snap
		}
		lastMissing = missing
		if wrongRev != "" {
			lastSample = wrongRev
		} else {
			lastSample = sample
		}
		time.Sleep(500 * time.Millisecond)
	}

	dumpDiagnostics(t, cs, mongoClient, ns)
	t.Fatalf("timed out after %s waiting for %d keys in event-sink (missing=%d sample=%q lastErr=%v)",
		timeout, len(wantKeys), lastMissing, lastSample, lastQueryErr)
	return nil
}

func writeDocBatch(t *testing.T, coll *mongo.Collection, prefix string, count int, val string) []string {
	t.Helper()
	keys := make([]string, 0, count)
	docs := make([]any, 0, count)
	for i := range count {
		id := fmt.Sprintf("%s-%04d", prefix, i)
		keys = append(keys, id)
		docs = append(docs, bson.M{"_id": id, "val": val, "seq": i})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany batch %s: %v", prefix, err)
	}
	return keys
}

type backgroundWriter struct {
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
	mu       sync.Mutex
	keys     []string
	errCnt   atomic.Int64
}

func startBackgroundWriter(t *testing.T, coll *mongo.Collection, prefix, val string) *backgroundWriter {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	bw := &backgroundWriter{
		cancel: cancel,
		done:   make(chan struct{}),
	}

	go func() {
		defer close(bw.done)
		ticker := time.NewTicker(35 * time.Millisecond)
		defer ticker.Stop()

		seq := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				id := fmt.Sprintf("%s-bg-%05d", prefix, seq)
				seq++
				wCtx, wCancel := context.WithTimeout(ctx, 5*time.Second)
				_, err := coll.InsertOne(wCtx, bson.M{"_id": id, "val": val, "seq": seq})
				wCancel()
				if err != nil {
					if ctx.Err() == nil {
						bw.errCnt.Add(1)
					}
					continue
				}
				bw.mu.Lock()
				bw.keys = append(bw.keys, id)
				bw.mu.Unlock()
			}
		}
	}()

	t.Cleanup(func() {
		bw.halt()
	})

	return bw
}

func (b *backgroundWriter) halt() {
	b.stopOnce.Do(func() {
		b.cancel()
		<-b.done
	})
}

func (b *backgroundWriter) stop(t *testing.T) []string {
	t.Helper()
	b.halt()
	if errs := b.errCnt.Load(); errs > 0 {
		t.Fatalf("background writer encountered %d insert errors", errs)
	}
	b.mu.Lock()
	keys := slices.Clone(b.keys)
	b.mu.Unlock()
	if len(keys) == 0 {
		t.Fatal("background writer produced 0 documents during lifecycle transition")
	}
	return keys
}

func TestK8sE2E_PartitionLifecycle(t *testing.T) {
	cs, restCfg := newK8sClients(t)
	ns := createTestNamespace(t, cs)

	mongoClient, clusterURI := deployMongoReplicaSet(t, cs, restCfg, ns)
	coll := mongoClient.Database(testDBName).Collection(testCollName)

	// Seed 60 initial documents BEFORE deploying any CDC pods to test multi-pod bootstrap.
	bootstrapKeys := writeDocBatch(t, coll, "boot", 60, "bootstrap")
	allExpectedKeys := append([]string{}, bootstrapKeys...)

	deployEventSink(t, cs, ns)
	createConsumerConfigMap(t, cs, ns, clusterURI)

	// 1. Initial 2-pod deployment: converges to 2 ready pods owning all 12 partitions (6 each, zero overlap).
	deployConsumerDeployment(t, cs, ns, blueDeployName, 2, "v1")
	pods := waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       2,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v1": 2},
	}, 120*time.Second)
	t.Logf("phase 1: initial 2-pod deployment converged (partitions=%d): pods=%v", totalPartitions, pods)

	snap := waitForSinkKeys(t, cs, mongoClient, ns, bootstrapKeys, "v1", 60*time.Second)
	for _, k := range bootstrapKeys {
		if !snap.Keys[k].SawBootstrap {
			t.Errorf("bootstrap key %s did not record SawBootstrap=true", k)
		}
	}

	// Poll until bootstrap_active gauge returns to 0 on every pod (accounts for cursor teardown / empty partitions).
	wantInactive := fmt.Sprintf(`go_mongo_cdc_bootstrap_active{collection="%s",database="%s"} 0`, testCollName, testDBName)
	bootDoneDeadline := time.Now().Add(30 * time.Second)
	for {
		allInactive := true
		var lastReason string
		for _, podName := range pods {
			mCtx, mCancel := context.WithTimeout(context.Background(), 5*time.Second)
			body, err := scrapePodMetrics(mCtx, cs, ns, podName)
			mCancel()
			if err != nil {
				allInactive = false
				lastReason = fmt.Sprintf("scrape %s: %v", podName, err)
				break
			}
			if !hasMetricLine(body, wantInactive) {
				allInactive = false
				lastReason = fmt.Sprintf("pod %s missing %q", podName, wantInactive)
				break
			}
		}
		if allInactive {
			break
		}
		if time.Now().After(bootDoneDeadline) {
			dumpDiagnostics(t, cs, mongoClient, ns)
			t.Fatalf("bootstrap_active gauge did not return to 0 across all pods: %s", lastReason)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Verify live insert, update, replace, and delete events flow across the 2 pods.
	liveKeys := writeDocBatch(t, coll, "live", 24, "v1-live")
	allExpectedKeys = append(allExpectedKeys, liveKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, liveKeys, "v1", 60*time.Second)

	crudCtx, crudCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if _, err := coll.UpdateOne(crudCtx, bson.M{"_id": "live-0000"}, bson.M{"$set": bson.M{"val": "updated"}}); err != nil {
		crudCancel()
		t.Fatalf("live UpdateOne: %v", err)
	}
	if _, err := coll.ReplaceOne(crudCtx, bson.M{"_id": "live-0001"}, bson.M{"_id": "live-0001", "val": "replaced"}); err != nil {
		crudCancel()
		t.Fatalf("live ReplaceOne: %v", err)
	}
	if _, err := coll.DeleteOne(crudCtx, bson.M{"_id": "live-0002"}); err != nil {
		crudCancel()
		t.Fatalf("live DeleteOne: %v", err)
	}
	crudCancel()

	crudDeadline := time.Now().Add(30 * time.Second)
	var lastCRUDErr error
	var lastCRUDObs string
	for {
		qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
		s, err := querySinkEvents(qCtx, cs, ns)
		qCancel()
		if err == nil {
			lastCRUDErr = nil
			if slices.Contains(s.Keys["live-0000"].Ops, "update") &&
				slices.Contains(s.Keys["live-0001"].Ops, "replace") &&
				slices.Contains(s.Keys["live-0002"].Ops, "delete") {
				break
			}
			lastCRUDObs = fmt.Sprintf("0=%v 1=%v 2=%v", s.Keys["live-0000"].Ops, s.Keys["live-0001"].Ops, s.Keys["live-0002"].Ops)
		} else {
			lastCRUDErr = err
		}
		if time.Now().After(crudDeadline) {
			dumpDiagnostics(t, cs, mongoClient, ns)
			t.Fatalf("timed out waiting for live update/replace/delete operations in event-sink (obs=%s err=%v)", lastCRUDObs, lastCRUDErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Log("phase 1: verified multi-pod bootstrap (60 docs) + live insert/update/replace/delete")

	// 2. Scale UP: 2 -> 4 replicas under active writes.
	bwUp := startBackgroundWriter(t, coll, "scaleup", "scaleup")
	scaleDeployment(t, cs, ns, blueDeployName, 4)
	pods = waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       4,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v1": 4},
	}, 120*time.Second)
	upBgKeys := bwUp.stop(t)
	postUpKeys := writeDocBatch(t, coll, "postup", 30, "postup")
	allExpectedKeys = append(allExpectedKeys, upBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postUpKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, append(upBgKeys, postUpKeys...), "v1", 60*time.Second)
	t.Logf("phase 2: scale-up 2->4 converged with zero data loss (bg=%d, pods=%v)", len(upBgKeys), pods)

	// 3. Graceful pod restart (SIGTERM + clean deregister + ReplicaSet replacement) under active writes.
	victimGraceful := pods[0]
	bwGraceful := startBackgroundWriter(t, coll, "graceful", "graceful")
	delCtx, delCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.CoreV1().Pods(ns).Delete(delCtx, victimGraceful, metav1.DeleteOptions{}); err != nil {
		delCancel()
		t.Fatalf("graceful delete pod %s: %v", victimGraceful, err)
	}
	delCancel()
	pods = waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       4,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v1": 4},
		forbidPods:     []string{victimGraceful},
	}, 120*time.Second)
	gracefulBgKeys := bwGraceful.stop(t)
	postGracefulKeys := writeDocBatch(t, coll, "postgraceful", 30, "postgraceful")
	allExpectedKeys = append(allExpectedKeys, gracefulBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postGracefulKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, append(gracefulBgKeys, postGracefulKeys...), "v1", 60*time.Second)
	t.Logf("phase 3: graceful restart of %s converged with zero data loss (bg=%d, pods=%v)", victimGraceful, len(gracefulBgKeys), pods)

	// 4. Hard pod crash (GracePeriodSeconds=0, SIGKILL without deregister -> WorkerTimeout dead-worker eviction).
	victimCrash := pods[0]
	bwCrash := startBackgroundWriter(t, coll, "crash", "crash")
	zeroGrace := int64(0)
	crashCtx, crashCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.CoreV1().Pods(ns).Delete(crashCtx, victimCrash, metav1.DeleteOptions{
		GracePeriodSeconds: &zeroGrace,
	}); err != nil {
		crashCancel()
		t.Fatalf("force-delete pod %s: %v", victimCrash, err)
	}
	crashCancel()
	pods = waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       4,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v1": 4},
		forbidPods:     []string{victimCrash},
	}, 120*time.Second)
	crashBgKeys := bwCrash.stop(t)
	postCrashKeys := writeDocBatch(t, coll, "postcrash", 30, "postcrash")
	allExpectedKeys = append(allExpectedKeys, crashBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postCrashKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, append(crashBgKeys, postCrashKeys...), "v1", 60*time.Second)
	t.Logf("phase 4: hard crash of %s pruned & recovered with zero data loss (bg=%d, pods=%v)", victimCrash, len(crashBgKeys), pods)

	// 5. Scale DOWN: 4 -> 2 replicas under active writes.
	bwDown := startBackgroundWriter(t, coll, "scaledown", "scaledown")
	scaleDeployment(t, cs, ns, blueDeployName, 2)
	pods = waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       2,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v1": 2},
	}, 120*time.Second)
	downBgKeys := bwDown.stop(t)
	postDownKeys := writeDocBatch(t, coll, "postdown", 30, "postdown")
	allExpectedKeys = append(allExpectedKeys, downBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postDownKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, append(downBgKeys, postDownKeys...), "v1", 60*time.Second)
	t.Logf("phase 5: scale-down 4->2 converged with zero data loss (bg=%d, pods=%v)", len(downBgKeys), pods)

	// 6. Zero-downtime Rolling Update (v1 -> v2, MaxSurge=1 MaxUnavailable=0) under active writes.
	bwRollout := startBackgroundWriter(t, coll, "rollout", "rollout")
	rolloutUpdateDeploymentRev(t, cs, ns, blueDeployName, "v2")
	pods = waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       2,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v2": 2},
	}, 150*time.Second)
	rolloutBgKeys := bwRollout.stop(t)
	postRolloutKeys := writeDocBatch(t, coll, "postrollout", 30, "postrollout")
	allExpectedKeys = append(allExpectedKeys, rolloutBgKeys...)
	allExpectedKeys = append(allExpectedKeys, postRolloutKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, rolloutBgKeys, "", 60*time.Second)
	waitForSinkKeys(t, cs, mongoClient, ns, postRolloutKeys, "v2", 60*time.Second)
	t.Logf("phase 6: rolling update v1->v2 converged with zero data loss (bg=%d, pods=%v)", len(rolloutBgKeys), pods)

	// 7. Blue/Green Deployment Cutover: deploy green (2 replicas) sharing the same consumerGroup,
	// verify 4-pod coexistence, then delete blue Deployment and verify 2-pod green takeover.
	bwBG := startBackgroundWriter(t, coll, "bluegreen", "bluegreen")
	deployConsumerDeployment(t, cs, ns, greenDeployName, 2, "green")
	coexistPods := waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       4,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"v2": 2, "green": 2},
	}, 120*time.Second)
	t.Logf("phase 7: blue+green 4-pod coexistence converged: pods=%v", coexistPods)

	delDepCtx, delDepCancel := context.WithTimeout(context.Background(), 15*time.Second)
	if err := cs.AppsV1().Deployments(ns).Delete(delDepCtx, blueDeployName, metav1.DeleteOptions{}); err != nil {
		delDepCancel()
		t.Fatalf("delete blue deployment %s: %v", blueDeployName, err)
	}
	delDepCancel()

	greenPods := waitForClusterConvergence(t, cs, mongoClient, ns, convergenceSpec{
		wantPods:       2,
		wantPartitions: totalPartitions,
		wantRevCounts:  map[string]int{"green": 2},
	}, 120*time.Second)
	bgKeys := bwBG.stop(t)
	postGreenKeys := writeDocBatch(t, coll, "postgreen", 30, "postgreen")
	allExpectedKeys = append(allExpectedKeys, bgKeys...)
	allExpectedKeys = append(allExpectedKeys, postGreenKeys...)
	waitForSinkKeys(t, cs, mongoClient, ns, postGreenKeys, "green", 60*time.Second)

	// Final invariant: EVERY key written across all 7 lifecycle phases arrived in event-sink.
	waitForSinkKeys(t, cs, mongoClient, ns, allExpectedKeys, "", 60*time.Second)
	t.Logf("phase 7: blue/green cutover converged (greenPods=%v); verified all %d keys across all 7 K8s lifecycle phases",
		greenPods, len(allExpectedKeys))
}
