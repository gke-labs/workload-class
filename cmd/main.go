/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"crypto/tls"
	"flag"
	"os"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/controller"
	wcmetrics "github.com/gke-labs/workload-class/internal/metrics"
	"github.com/gke-labs/workload-class/internal/utils"
	internalwebhook "github.com/gke-labs/workload-class/internal/webhook"
	webhookv1 "github.com/gke-labs/workload-class/internal/webhook/v1"
	// +kubebuilder:scaffold:imports
)

const (
	defaultKubeAPIQPS   = 0.0
	defaultKubeAPIBurst = 0
)

// applyRestConfigRateLimits overrides cfg.QPS and cfg.Burst when the corresponding
// flag value is non-zero. A value of 0 leaves controller-runtime's default intact
// (since controller-runtime v0.21, GetConfigOrDie returns negative values to disable
// client-side throttling in favor of server-side API Priority and Fairness).
// Positive values configure a client-side token-bucket limiter, and negative values
// (e.g. -1) are passed through to explicitly disable client-side limiting.
func applyRestConfigRateLimits(cfg *rest.Config, qps float64, burst int) {
	if cfg == nil {
		return
	}
	if qps != 0 {
		cfg.QPS = float32(qps)
	}
	if burst != 0 {
		cfg.Burst = burst
	}
}

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(workloadsv1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var enableInitialResources bool
	var enableResourceManagement bool
	var coordinatedHPAVPAResources string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", defaultKubeAPIQPS,
		"QPS limit when talking to the Kubernetes API server. 0 keeps controller-runtime's default "+
			"(client-side limiting disabled); a positive value enables a client-side limit; "+
			"a negative value (e.g. -1) is passed through to explicitly disable the limiter.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", defaultKubeAPIBurst,
		"Burst limit when talking to the Kubernetes API server. 0 keeps controller-runtime's default "+
			"(client-side limiting disabled); a positive value sets the client-side burst; "+
			"a negative value (e.g. -1) is passed through.")
	flag.BoolVar(&enableResourceManagement, "enable-resource-management", true,
		"If set, the manager creates and manages the autoscalers that the resourceManagement of a WorkloadClass asks "+
			"for on the Deployments and StatefulSets it governs. Use --enable-resource-management=false to turn this off; "+
			"existing managed autoscalers are then left as they are.")
	flag.StringVar(&coordinatedHPAVPAResources, "coordinated-hpa-vpa-resources", "",
		"Comma-separated list of the resources (cpu, memory) for which the platform coordinates horizontal scaling on "+
			"utilization with rightsizing. By default, a resource whose utilization a WorkloadClass scales on is left out "+
			"of rightsizing. Only list a resource if the platform keeps the two autoscalers from fighting over its request.")
	flag.BoolVar(&enableInitialResources, "enable-initial-resources", true,
		"If set, the Pod webhook fills in the initialResources of a WorkloadClass on the containers of the Pods it "+
			"governs. Use --enable-initial-resources=false to turn off this Pod mutation without affecting placement.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	coordinatedResources, err := utils.ParseCoordinatedResources(coordinatedHPAVPAResources)
	if err != nil {
		setupLog.Error(err, "Invalid --coordinated-hpa-vpa-resources")
		os.Exit(1)
	}

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	// The workload autoscaling controllers watch every Deployment and StatefulSet in the cluster, so their
	// cached copies are trimmed down to the fields that the controllers read.
	cacheByObject := controller.WorkloadCacheByObject()
	// Only the cluster autoscaler status ConfigMap is read (for Spot capacity detection), so scope the
	// ConfigMap informer to it rather than caching every ConfigMap in the cluster.
	cacheByObject[&corev1.ConfigMap{}] = cache.ByObject{
		Namespaces: map[string]cache.Config{controller.ClusterAutoscalerStatusNamespace: {}},
		Field:      fields.OneTermEqualSelector("metadata.name", controller.ClusterAutoscalerStatusName),
	}

	restConfig := ctrl.GetConfigOrDie()
	applyRestConfigRateLimits(restConfig, kubeAPIQPS, kubeAPIBurst)

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "63ace8e3.gke.io",
		// VerticalPodAutoscalers are handled as unstructured objects. Read them from the cache, like typed
		// objects, rather than from the API server on every reconcile.
		Client: client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Cache:  cache.Options{ByObject: cacheByObject},
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	// The disruption webhook queues Per-Pod PDB lease requests for subjects allowed to disrupt outside of a
	// disruption window, and the WorkloadClass controller applies them. Both run in this process, so they share
	// an in-memory tracker. This requires the webhook and the controller to run in the same replica: with
	// multiple replicas, requests received by a non-leader replica would never be applied.
	leaseTracker := utils.NewPendingLeaseTracker(utils.DefaultPendingLeaseBufferSize)

	// Rightsizing needs the VerticalPodAutoscaler CRD. It is looked up once: watching a kind that the API
	// server does not serve would keep the manager from starting.
	vpaInstalled, err := controller.IsVPAInstalled(mgr.GetRESTMapper())
	if err != nil {
		setupLog.Error(err, "Failed to check whether the VerticalPodAutoscaler CRD is installed")
		os.Exit(1)
	}
	setupLog.Info("Checked for the VerticalPodAutoscaler CRD", "installed", vpaInstalled)

	if err := (&controller.WorkloadClassReconciler{
		Client:               mgr.GetClient(),
		APIReader:            mgr.GetAPIReader(),
		Scheme:               mgr.GetScheme(),
		Recorder:             mgr.GetEventRecorder("workloadclass-controller"),
		LeaseTracker:         leaseTracker,
		VPAInstalled:         vpaInstalled,
		CoordinatedResources: coordinatedResources,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "WorkloadClass")
		os.Exit(1)
	}
	if err := (&controller.WorkloadClassGuardrailReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "WorkloadClassGuardrail")
		os.Exit(1)
	}

	setupLog.Info("Registering disruption webhook")
	mgr.GetWebhookServer().Register("/validate-disruption", &admission.Webhook{
		Handler: &internalwebhook.DisruptionWebhook{
			Client:         mgr.GetClient(),
			Recorder:       mgr.GetEventRecorder("disruption-webhoook"),
			LeaseTracker:   leaseTracker,
			BlockedTracker: utils.NewBlockedPodTracker(),
		},
	})

	// nolint:goconst
	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err := webhookv1.SetupWorkloadClassGuardrailWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "WorkloadClassGuardrail")
			os.Exit(1)
		}
	}
	if err := (&controller.GKESpotPlacementPolicyReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "gkespotplacementpolicy")
		os.Exit(1)
	}
	if err := (&controller.GKESpotPlacementReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorder("gkespotplacement-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "gkespotplacement")
		os.Exit(1)
	}
	if enableResourceManagement {
		// Report the number of managed autoscalers on the metrics endpoint.
		ctrlmetrics.Registry.MustRegister(wcmetrics.NewManagedAutoscalersCollector(mgr.GetClient(), vpaInstalled))

		// One controller per kind of workload that resource management governs.
		for _, kind := range []string{utils.DeploymentKind, utils.StatefulSetKind} {
			if err := (&controller.WorkloadAutoscalingReconciler{
				Client:               mgr.GetClient(),
				Scheme:               mgr.GetScheme(),
				Recorder:             mgr.GetEventRecorder("workloadautoscaling-controller"),
				Kind:                 kind,
				VPAInstalled:         vpaInstalled,
				CoordinatedResources: coordinatedResources,
			}).SetupWithManager(mgr); err != nil {
				setupLog.Error(err, "Failed to create controller", "controller", "workloadautoscaling", "kind", kind)
				os.Exit(1)
			}
		}
	}
	// nolint:goconst
	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err := webhookv1.SetupPodWebhookWithManager(mgr, enableInitialResources); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "Pod")
			os.Exit(1)
		}
		if err := webhookv1.SetupPodDisruptionBudgetWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "PodDisruptionBudget")
			os.Exit(1)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
