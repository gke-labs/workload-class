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
	"fmt"
	"strings"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"

	"github.com/gke-labs/workload-class/internal/utils"
)

// SetupWorkloadClassGuardrailWebhookWithManager registers GKE Spot parameter validation.
func SetupWorkloadClassGuardrailWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &workloadsv1alpha1.WorkloadClassGuardrail{}).
		WithValidator(&spotGuardrailValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-workloads-x-k8s-io-v1alpha1-workloadclassguardrail,mutating=false,failurePolicy=fail,sideEffects=None,groups=workloads.x-k8s.io,resources=workloadclassguardrails,verbs=create;update,versions=v1alpha1,name=vspot-guardrail.workloads.gke.io,admissionReviewVersions=v1

// The upstream webhook owns disruption validation and other plugins own their respective parameters.
type spotGuardrailValidator struct{}

func (*spotGuardrailValidator) ValidateCreate(_ context.Context, obj *workloadsv1alpha1.WorkloadClassGuardrail) (admission.Warnings, error) {
	if violations := utils.ValidatePlacementConstraints(obj.Spec.Constraints.Placement); len(violations) > 0 {
		return nil, fmt.Errorf("invalid spec.constraints.placement: %s", strings.Join(violations, "; "))
	}
	return nil, nil
}

func (v *spotGuardrailValidator) ValidateUpdate(ctx context.Context, _, obj *workloadsv1alpha1.WorkloadClassGuardrail) (admission.Warnings, error) {
	return v.ValidateCreate(ctx, obj)
}

func (*spotGuardrailValidator) ValidateDelete(context.Context, *workloadsv1alpha1.WorkloadClassGuardrail) (admission.Warnings, error) {
	return nil, nil
}
