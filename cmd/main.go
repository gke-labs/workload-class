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
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	vpav1 "k8s.io/autoscaler/vertical-pod-autoscaler/pkg/apis/autoscaling.k8s.io/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	workloadsv1 "github.com/gke-labs/workload-class/api/v1"
	"github.com/gke-labs/workload-class/internal/controller"
	"github.com/gke-labs/workload-class/internal/utils"
	internalwebhook "github.com/gke-labs/workload-class/internal/webhook"
	webhookv1 "github.com/gke-labs/workload-class/internal/webhook/v1"
	// +kubebuilder:scaffold:imports
)

const (
	defaultKubeAPIQPS   = 0.0
	defaultKubeAPIBurst = 0
)

// validateRestConfigRateLimits rejects flag combinations that break client-go's token-bucket
// rate limiter. A positive QPS enables rate.NewLimiter, where a negative burst causes Wait to
// fail every request with "exceeds limiter's burst".
func validateRestConfigRateLimits(qps float64, burst int) error {
	if qps > 0 && burst < 0 {
		return fmt.Errorf("--kube-api-burst (%d) must be >= 0 when --kube-api-qps (%v) is positive", burst, qps)
	}
	return nil
}

// applyRestConfigRateLimits overrides cfg.QPS and cfg.Burst when the corresponding
// flag value is non-zero. A value of 0 leaves controller-runtime's default intact
// (since controller-runtime v0.21, GetConfigOrDie returns QPS: -1, Burst: 0 to disable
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

// splitList splits a comma-separated flag value, dropping surrounding spaces and empty items.
func splitList(value string) []string {
	var items []string
	for item := range strings.SplitSeq(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(workloadsv1.AddToScheme(scheme))
	// The VerticalPodAutoscaler types are registered even when the API isn't installed: the controllers only watch
	// them when it is. The CustomResourceDefinition type is used to detect VerticalPodAutoscaler capabilities.
	utilruntime.Must(vpav1.AddToScheme(scheme))
	utilruntime.Must(apiextensionsv1.AddToScheme(scheme))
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
			"(client-side limiting disabled); a positive value sets the client-side burst (only effective "+
			"when client-side QPS limiting is enabled); a negative value is only allowed when --kube-api-qps <= 0.")
	flag.BoolVar(&enableResourceManagement, "enable-resource-management", true,
		"If set, the controller creates and manages a HorizontalPodAutoscaler and a VerticalPodAutoscaler for each "+
			"Deployment and StatefulSet governed by a WorkloadClass with resourceManagement. Set to false to turn the "+
			"feature off without a rollback; existing managed autoscalers are then left in place.")
	flag.StringVar(&coordinatedHPAVPAResources, "coordinated-hpa-vpa-resources", "",
		"Comma-separated resources (cpu, memory) for which the platform coordinates the HorizontalPodAutoscaler and "+
			"the VerticalPodAutoscaler, so that rightsizing keeps them even when autoscaling targets their utilization. "+
			"On GKE, where HPA Rightsizing coordinates CPU, set it to cpu.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if err := validateRestConfigRateLimits(kubeAPIQPS, kubeAPIBurst); err != nil {
		setupLog.Error(err, "Invalid Kubernetes API rate limit flags")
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

	restConfig := ctrl.GetConfigOrDie()
	if kubeAPIQPS == 0 && kubeAPIBurst > 0 && restConfig.QPS <= 0 {
		setupLog.Info("Ignoring --kube-api-burst because client-side rate limiting is disabled",
			"kube-api-qps", restConfig.QPS, "kube-api-burst", kubeAPIBurst)
	}
	applyRestConfigRateLimits(restConfig, kubeAPIQPS, kubeAPIBurst)

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "63ace8e3.gke.io",
		// Only the cluster autoscaler status ConfigMap is read (for Spot capacity detection), so scope the
		// ConfigMap informer to it rather than caching every ConfigMap in the cluster.
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				&corev1.ConfigMap{}: {
					Namespaces: map[string]cache.Config{controller.ClusterAutoscalerStatusNamespace: {}},
					Field:      fields.OneTermEqualSelector("metadata.name", controller.ClusterAutoscalerStatusName),
				},
				// The workload autoscaling controllers cache every Deployment and StatefulSet in the cluster, but only
				// read their metadata and Pod template labels, so the rest is dropped to limit memory use.
				&appsv1.Deployment{}:  {Transform: controller.TrimWorkloadForCache},
				&appsv1.StatefulSet{}: {Transform: controller.TrimWorkloadForCache},
			},
		},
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

	coordinatedResources, err := utils.ParseCoordinatedResources(splitList(coordinatedHPAVPAResources))
	if err != nil {
		setupLog.Error(err, "Invalid --coordinated-hpa-vpa-resources")
		os.Exit(1)
	}
	autoscalerCapabilities := utils.AutoscalerCapabilities{CoordinatedResources: coordinatedResources}
	detectCtx, cancelDetect := context.WithTimeout(context.Background(), time.Minute)
	err = controller.DetectVPA(detectCtx, mgr.GetRESTMapper(), mgr.GetAPIReader(), &autoscalerCapabilities)
	cancelDetect()
	if err != nil {
		if !autoscalerCapabilities.VPAInstalled {
			setupLog.Error(err, "Failed to detect the VerticalPodAutoscaler")
			os.Exit(1)
		}
		setupLog.Error(err, "Failed to detect VerticalPodAutoscaler capabilities")
	}
	setupLog.Info("Detected autoscaler capabilities",
		"vpaInstalled", autoscalerCapabilities.VPAInstalled,
		"inPlaceOrRecreate", autoscalerCapabilities.InPlaceOrRecreate,
		"coordinatedResources", autoscalerCapabilities.CoordinatedResources)

	// The disruption webhook queues Per-Pod PDB lease requests for subjects allowed to disrupt outside of a
	// disruption window, and the WorkloadClass controller applies them. Both run in this process, so they share
	// an in-memory tracker. This requires the webhook and the controller to run in the same replica: with
	// multiple replicas, requests received by a non-leader replica would never be applied.
	leaseTracker := utils.NewPendingLeaseTracker(utils.DefaultPendingLeaseBufferSize)

	if err := (&controller.WorkloadClassReconciler{
		Client:       mgr.GetClient(),
		APIReader:    mgr.GetAPIReader(),
		Scheme:       mgr.GetScheme(),
		Recorder:     mgr.GetEventRecorder("workloadclass-controller"),
		LeaseTracker: leaseTracker,
		VPAInstalled: autoscalerCapabilities.VPAInstalled,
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
		if err := controller.SetupWorkloadAutoscalingControllers(mgr, autoscalerCapabilities); err != nil {
			setupLog.Error(err, "Failed to create controller", "controller", "workloadautoscaling")
			os.Exit(1)
		}
	}
	// nolint:goconst
	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err := webhookv1.SetupPodWebhookWithManager(mgr); err != nil {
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
