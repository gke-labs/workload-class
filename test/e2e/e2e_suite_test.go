//go:build e2e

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

package e2e

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gke-labs/workload-class/test/utils"
)

const (
	managerImage = "example.com/gke-spot:v0.0.1"
	namespace    = "gke-spot-system"
)

// TestE2E runs the GKE plugin alongside the upstream controllers on a disposable Kind cluster.
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "GKE Spot plugin e2e suite")
}

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(2 * time.Second)

	By("checking that kubectl targets the dedicated Kind cluster")
	cluster := os.Getenv("KIND_CLUSTER")
	Expect(cluster).NotTo(BeEmpty(), "use make test-e2e to create an isolated Kind cluster")
	current, err := utils.Run(exec.Command("kubectl", "config", "current-context"))
	Expect(err).NotTo(HaveOccurred())
	Expect(strings.TrimSpace(current)).To(Equal("kind-" + cluster))

	By("building and loading the plugin image")
	_, err = utils.Run(exec.Command("make", "docker-build", "IMG="+managerImage))
	Expect(err).NotTo(HaveOccurred())
	Expect(utils.LoadImageToKindClusterWithName(managerImage)).To(Succeed())

	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") != "true" && !utils.IsCertManagerCRDsInstalled() {
		By("installing cert-manager")
		Expect(utils.InstallCertManager()).To(Succeed())
	}
	installUpstream()

	By("deploying the GKE plugin to a restricted namespace")
	_, err = utils.Run(exec.Command("kubectl", "create", "ns", namespace))
	Expect(err).NotTo(HaveOccurred())
	_, err = utils.Run(exec.Command("kubectl", "label", "ns", namespace, "pod-security.kubernetes.io/enforce=restricted"))
	Expect(err).NotTo(HaveOccurred())
	_, err = utils.Run(exec.Command("make", "deploy", "IMG="+managerImage))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		By("checking that uninstalling the plugin preserves the upstream APIs")
		_, err := utils.Run(exec.Command("make", "undeploy"))
		Expect(err).NotTo(HaveOccurred())
		_, err = utils.Run(exec.Command("kubectl", "get", "crd",
			"workloadclasses.workloads.x-k8s.io", "workloadclassguardrails.workloads.x-k8s.io"))
		Expect(err).NotTo(HaveOccurred())
	})
	_, err = utils.Run(exec.Command("kubectl", "rollout", "status", "deployment/gke-spot-controller-manager",
		"-n", namespace, "--timeout=3m"))
	Expect(err).NotTo(HaveOccurred())

	// The Pod webhook fails open, so admission can succeed before the API server trusts the serving certificate.
	By("waiting for cert-manager to inject the webhook CA bundles")
	_, err = utils.Run(exec.Command("kubectl", "wait", "--for=jsonpath={.webhooks[0].clientConfig.caBundle}", "--timeout=2m",
		"mutatingwebhookconfiguration/gke-spot-mutating-webhook-configuration",
		"validatingwebhookconfiguration/gke-spot-validating-webhook-configuration",
		"validatingwebhookconfiguration/workload-class-validating-webhook-configuration"))
	Expect(err).NotTo(HaveOccurred())
})

// installUpstream uses the exact module under test. Only the test cluster receives upstream resources;
// make deploy and make undeploy manage the plugin alone. Kind teardown cleans up the prerequisites.
func installUpstream() {
	By("building and loading the pinned upstream WorkloadClass image")
	dir, err := utils.Run(exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/workload-class"))
	Expect(err).NotTo(HaveOccurred())
	dir = strings.TrimSpace(dir)
	Expect(filepath.IsAbs(dir)).To(BeTrue())
	const image = "example.com/workload-class:v0.0.1"
	_, err = utils.Run(exec.Command("docker", "build", "-t", image, dir))
	Expect(err).NotTo(HaveOccurred())
	Expect(utils.LoadImageToKindClusterWithName(image)).To(Succeed())

	By("deploying the upstream API and controllers without the provisional upstream GKE policy")
	overlay := GinkgoT().TempDir()
	Expect(os.CopyFS(filepath.Join(overlay, "config"), os.DirFS(filepath.Join(dir, "config")))).To(Succeed())
	Expect(os.CopyFS(overlay, os.DirFS("upstream"))).To(Succeed())
	_, err = utils.Run(exec.Command("kubectl", "apply", "-k", overlay))
	Expect(err).NotTo(HaveOccurred())
	_, err = utils.Run(exec.Command("kubectl", "rollout", "status", "deployment/workload-class-controller-manager",
		"-n", "workload-class-system", "--timeout=3m"))
	Expect(err).NotTo(HaveOccurred())
}
