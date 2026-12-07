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

package utils

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2" // nolint:revive,staticcheck
)

const (
	certmanagerVersion = "v1.20.0"
	certmanagerURLTmpl = "https://github.com/cert-manager/cert-manager/releases/download/%s/cert-manager.yaml"

	metricsServerVersion = "v0.9.1"
	metricsServerURLTmpl = "https://github.com/kubernetes-sigs/metrics-server/releases/download/%s/components.yaml"

	// vpaModule is the Go module of the VerticalPodAutoscaler. InstallVPA applies the deploy manifests of the module
	// version in go.mod, so the e2e tests run against the VPA release whose API the controller is built with.
	vpaModule = "k8s.io/autoscaler/vertical-pod-autoscaler"

	defaultKindBinary  = "kind"
	defaultKindCluster = "kind"
)

func warnError(err error) {
	_, _ = fmt.Fprintf(GinkgoWriter, "warning: %v\n", err)
}

// Run executes the provided command within this context
func Run(cmd *exec.Cmd) (string, error) {
	dir, _ := GetProjectDir()
	cmd.Dir = dir

	if err := os.Chdir(cmd.Dir); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "chdir dir: %q\n", err)
	}

	cmd.Env = append(os.Environ(), "GO111MODULE=on")
	command := strings.Join(cmd.Args, " ")
	_, _ = fmt.Fprintf(GinkgoWriter, "running: %q\n", command)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%q failed with error %q: %w", command, string(output), err)
	}

	return string(output), nil
}

// UninstallCertManager uninstalls the cert manager
func UninstallCertManager() {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "delete", "-f", url)
	if _, err := Run(cmd); err != nil {
		warnError(err)
	}

	// Delete leftover leases in kube-system (not cleaned by default)
	kubeSystemLeases := []string{
		"cert-manager-cainjector-leader-election",
		"cert-manager-controller",
	}
	for _, lease := range kubeSystemLeases {
		cmd = exec.Command("kubectl", "delete", "lease", lease,
			"-n", "kube-system", "--ignore-not-found", "--force", "--grace-period=0")
		if _, err := Run(cmd); err != nil {
			warnError(err)
		}
	}
}

// InstallCertManager installs the cert manager bundle.
func InstallCertManager() error {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "apply", "-f", url)
	if _, err := Run(cmd); err != nil {
		return err
	}
	// Wait for cert-manager-webhook to be ready, which can take time if cert-manager
	// was re-installed after uninstalling on a cluster.
	cmd = exec.Command("kubectl", "wait", "deployment.apps/cert-manager-webhook",
		"--for", "condition=Available",
		"--namespace", "cert-manager",
		"--timeout", "5m",
	)

	_, err := Run(cmd)
	return err
}

// InstallMetricsServer installs metrics-server, which the HorizontalPodAutoscaler and the VerticalPodAutoscaler
// recommender read resource metrics from. Kind kubelets serve self-signed certificates, so metrics-server is run
// with --kubelet-insecure-tls.
func InstallMetricsServer() error {
	url := fmt.Sprintf(metricsServerURLTmpl, metricsServerVersion)
	if err := retryDownload(func() error {
		_, err := Run(exec.Command("kubectl", "apply", "-f", url))
		return err
	}); err != nil {
		return err
	}
	patch := `[{"op": "add", "path": "/spec/template/spec/containers/0/args/-", "value": "--kubelet-insecure-tls"}]`
	if _, err := Run(exec.Command("kubectl", "patch", "deployment", "metrics-server", "-n", "kube-system",
		"--type=json", "-p", patch)); err != nil {
		return err
	}
	_, err := Run(exec.Command("kubectl", "rollout", "status", "deployment/metrics-server", "-n", "kube-system",
		"--timeout=5m"))
	return err
}

// UninstallMetricsServer uninstalls metrics-server.
func UninstallMetricsServer() {
	url := fmt.Sprintf(metricsServerURLTmpl, metricsServerVersion)
	if err := retryDownload(func() error {
		_, err := Run(exec.Command("kubectl", "delete", "-f", url, "--ignore-not-found"))
		return err
	}); err != nil {
		warnError(err)
	}
}

// retryDownload runs fn, which reads manifests from a GitHub release, up to three times, because release downloads
// occasionally fail with transient server errors. fn must be idempotent. It returns the last error.
func retryDownload(fn func() error) error {
	var err error
	for attempt := range 3 {
		if attempt > 0 {
			time.Sleep(10 * time.Second)
		}
		if err = fn(); err == nil {
			return nil
		}
	}
	return err
}

// vpaManifests lists the deploy manifests of the VerticalPodAutoscaler in the order that the module's
// hack/vpa-process-yamls.sh applies them, and the Deployments to wait for.
var (
	vpaManifests = []string{
		"vpa-v1-crd-gen.yaml",
		"vpa-rbac.yaml",
		"updater-deployment.yaml",
		"recommender-deployment.yaml",
		"admission-controller-service.yaml",
		"admission-controller-deployment.yaml",
	}
	vpaDeployments = []string{"vpa-recommender", "vpa-updater", "vpa-admission-controller"}
)

// InstallVPA installs the VerticalPodAutoscaler (CRDs, RBAC, recommender, updater, and admission controller) from the
// deploy manifests of the module version in go.mod, as the module's hack/vpa-up.sh does. The admission controller's
// serving certificates are generated with the module's gencerts.sh, which needs openssl.
func InstallVPA() error {
	dir, err := vpaModuleDir()
	if err != nil {
		return err
	}
	for _, manifest := range vpaManifests[:2] {
		if _, err := Run(exec.Command("kubectl", "apply", "-f", filepath.Join(dir, "deploy", manifest))); err != nil {
			return err
		}
	}
	if _, err := Run(exec.Command("kubectl", "wait", "--for=condition=Established", "--timeout=1m",
		"crd/verticalpodautoscalers.autoscaling.k8s.io")); err != nil {
		return err
	}
	if _, err := Run(exec.Command("kubectl", "get", "secret", "vpa-tls-certs", "-n", "kube-system")); err != nil {
		gencerts := filepath.Join(dir, "pkg", "admission-controller", "gencerts.sh")
		if _, err := Run(exec.Command("bash", gencerts)); err != nil {
			return err
		}
	}
	for _, manifest := range vpaManifests[2:] {
		if _, err := Run(exec.Command("kubectl", "apply", "-f", filepath.Join(dir, "deploy", manifest))); err != nil {
			return err
		}
	}
	for _, deployment := range vpaDeployments {
		if _, err := Run(exec.Command("kubectl", "rollout", "status", "deployment/"+deployment, "-n", "kube-system",
			"--timeout=5m")); err != nil {
			return err
		}
	}
	return nil
}

// UninstallVPA uninstalls what InstallVPA installed, including the mutating webhook configuration that the admission
// controller registers and the generated certificates.
func UninstallVPA() {
	dir, err := vpaModuleDir()
	if err != nil {
		warnError(err)
		return
	}
	// Delete the webhook configuration first, so that no request reaches the webhook once its Service and Deployment
	// are gone.
	webhookCmd := exec.Command("kubectl", "delete", "mutatingwebhookconfiguration", "vpa-webhook-config",
		"--ignore-not-found")
	if _, err := Run(webhookCmd); err != nil {
		warnError(err)
	}
	for i := len(vpaManifests) - 1; i >= 0; i-- {
		cmd := exec.Command("kubectl", "delete", "-f", filepath.Join(dir, "deploy", vpaManifests[i]), "--ignore-not-found")
		if _, err := Run(cmd); err != nil {
			warnError(err)
		}
	}
	secretCmd := exec.Command("kubectl", "delete", "secret", "vpa-tls-certs", "-n", "kube-system", "--ignore-not-found")
	if _, err := Run(secretCmd); err != nil {
		warnError(err)
	}
}

// vpaModuleDir returns the directory of the VerticalPodAutoscaler module in the Go module cache, downloading it if
// needed.
func vpaModuleDir() (string, error) {
	if _, err := Run(exec.Command("go", "mod", "download", vpaModule)); err != nil {
		return "", err
	}
	out, err := Run(exec.Command("go", "list", "-m", "-f", "{{.Dir}}", vpaModule))
	if err != nil {
		return "", err
	}
	dir := strings.TrimSpace(out)
	if dir == "" {
		return "", fmt.Errorf("module %s is not in the module cache", vpaModule)
	}
	return dir, nil
}

// IsCertManagerCRDsInstalled checks if any Cert Manager CRDs are installed
// by verifying the existence of key CRDs related to Cert Manager.
func IsCertManagerCRDsInstalled() bool {
	// List of common Cert Manager CRDs
	certManagerCRDs := []string{
		"certificates.cert-manager.io",
		"issuers.cert-manager.io",
		"clusterissuers.cert-manager.io",
		"certificaterequests.cert-manager.io",
		"orders.acme.cert-manager.io",
		"challenges.acme.cert-manager.io",
	}

	// Execute the kubectl command to get all CRDs
	cmd := exec.Command("kubectl", "get", "crds")
	output, err := Run(cmd)
	if err != nil {
		return false
	}

	// Check if any of the Cert Manager CRDs are present
	crdList := GetNonEmptyLines(output)
	for _, crd := range certManagerCRDs {
		for _, line := range crdList {
			if strings.Contains(line, crd) {
				return true
			}
		}
	}

	return false
}

// LoadImageToKindClusterWithName loads a local docker image to the kind cluster
func LoadImageToKindClusterWithName(name string) error {
	cluster := defaultKindCluster
	if v, ok := os.LookupEnv("KIND_CLUSTER"); ok {
		cluster = v
	}
	kindOptions := []string{"load", "docker-image", name, "--name", cluster}
	kindBinary := defaultKindBinary
	if v, ok := os.LookupEnv("KIND"); ok {
		kindBinary = v
	}
	cmd := exec.Command(kindBinary, kindOptions...)
	_, err := Run(cmd)
	return err
}

// GetNonEmptyLines converts given command output string into individual objects
// according to line breakers, and ignores the empty elements in it.
func GetNonEmptyLines(output string) []string {
	var res []string
	elements := strings.SplitSeq(output, "\n")
	for element := range elements {
		if element != "" {
			res = append(res, element)
		}
	}

	return res
}

// GetProjectDir will return the directory where the project is
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return wd, fmt.Errorf("failed to get current working directory: %w", err)
	}
	wd = strings.ReplaceAll(wd, "/test/e2e", "")
	return wd, nil
}

// UncommentCode searches for target in the file and remove the comment prefix
// of the target content. The target content may span multiple lines.
func UncommentCode(filename, target, prefix string) error {
	// false positive
	// nolint:gosec
	content, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("failed to read file %q: %w", filename, err)
	}
	strContent := string(content)

	idx := strings.Index(strContent, target)
	if idx < 0 {
		return fmt.Errorf("unable to find the code %q to be uncommented", target)
	}

	out := new(bytes.Buffer)
	_, err = out.Write(content[:idx])
	if err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	scanner := bufio.NewScanner(bytes.NewBufferString(target))
	if !scanner.Scan() {
		return nil
	}
	for {
		if _, err = out.WriteString(strings.TrimPrefix(scanner.Text(), prefix)); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
		// Avoid writing a newline in case the previous line was the last in target.
		if !scanner.Scan() {
			break
		}
		if _, err = out.WriteString("\n"); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
	}

	if _, err = out.Write(content[idx+len(target):]); err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	// false positive
	// nolint:gosec
	if err = os.WriteFile(filename, out.Bytes(), 0644); err != nil {
		return fmt.Errorf("failed to write file %q: %w", filename, err)
	}

	return nil
}
