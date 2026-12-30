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

package v1

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

var _ = Describe("GKE Spot guardrail validation", func() {
	validator := &spotGuardrailValidator{}
	ctx := context.Background()

	It("rejects invalid GKE parameters on create and update, but allows deletion", func() {
		valid := newFallbackGuardrail("default", `"50%"`)
		invalid := newFallbackGuardrail("default", `"101%"`)
		_, err := validator.ValidateCreate(ctx, invalid)
		Expect(err).To(MatchError(ContainSubstring("maxFallbackRatio")))
		_, err = validator.ValidateUpdate(ctx, valid, invalid)
		Expect(err).To(MatchError(ContainSubstring("maxFallbackRatio")))
		_, err = validator.ValidateDelete(ctx, invalid)
		Expect(err).NotTo(HaveOccurred())
	})

	It("does not validate disruption or other providers' parameters", func() {
		obj := newFallbackGuardrail("default", `"50%"`)
		obj.Spec.Constraints.Disruption.DaysOfWeek = []string{"Funday"}
		other := newFallbackGuardrail("other", `"not-a-GKE-ratio"`).Spec.Constraints.Placement[0]
		other.Name = "other-plugin"
		obj.Spec.Constraints.Placement = append(obj.Spec.Constraints.Placement, other)
		warnings, err := validator.ValidateCreate(ctx, obj)
		Expect(err).NotTo(HaveOccurred())
		Expect(warnings).To(BeEmpty())
		_, err = validator.ValidateUpdate(ctx, obj, &workloadsv1alpha1.WorkloadClassGuardrail{})
		Expect(err).NotTo(HaveOccurred())
	})
})
