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
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// UserPDBEnforcementMode defines how WorkloadClassGuardrails handle user-authored PodDisruptionBudgets
// that violate disruption safety rules.
// +kubebuilder:validation:Enum=Allow;Warn;Enforce
type UserPDBEnforcementMode string

const (
	// UserPDBModeAllow permits all user-authored PDBs without warning or rejection (default).
	UserPDBModeAllow UserPDBEnforcementMode = "Allow"

	// UserPDBModeWarn admits violating user-authored PDBs with admission warnings.
	UserPDBModeWarn UserPDBEnforcementMode = "Warn"

	// UserPDBModeEnforce rejects violating user-authored PDBs at admission.
	UserPDBModeEnforce UserPDBEnforcementMode = "Enforce"
)

// UserPDBPolicy configures guardrail controls over user-authored PodDisruptionBudgets.
type UserPDBPolicy struct {
	// Mode controls enforcement: Allow (default), Warn (emit admission warnings), or Enforce (reject).
	// +optional
	// +kubebuilder:default="Allow"
	Mode UserPDBEnforcementMode `json:"mode,omitempty"`

	// BlockZeroDisruption flags user PDBs that statically allow zero evictions (maxUnavailable: 0 / 0% or minAvailable: 100%).
	// Defaults to true when mode is Warn or Enforce.
	// +optional
	// +kubebuilder:default=true
	BlockZeroDisruption *bool `json:"blockZeroDisruption,omitempty"`

	// BlockOverlapping flags user PDBs that co-select at least one active Pod alongside another user PDB in the same namespace.
	// Defaults to true when mode is Warn or Enforce.
	// +optional
	// +kubebuilder:default=true
	BlockOverlapping *bool `json:"blockOverlapping,omitempty"`
}

// Constraints defines the guardrails for WorkloadClasses.
type Constraints struct {
	// Disruption defines the constraints within which WorkloadClasses can set disruption policies.
	Disruption Disruption `json:"disruption"`

	// ResourceManagement defines the constraints within which WorkloadClasses can set autoscaling and rightsizing.
	// +optional
	ResourceManagement *ResourceManagementConstraints `json:"resourceManagement,omitempty"`
}

// ResourceManagementConstraints defines the constraints within which WorkloadClasses can set autoscaling and
// rightsizing. When several guardrails apply to a WorkloadClass, the strictest value wins. Unset constraints
// don't restrict WorkloadClasses.
type ResourceManagementConstraints struct {
	// AllowedRightsizingModes lists the rightsizing modes that WorkloadClasses may use. Empty allows all modes.
	// Quote "Off" in YAML, where an unquoted Off is read as a boolean.
	// +optional
	// +listType=set
	AllowedRightsizingModes []RightsizingMode `json:"allowedRightsizingModes,omitempty"`

	// AllowedUpdateStrategies lists the update strategies that WorkloadClasses may use with the Auto rightsizing
	// mode. Empty allows all strategies. Note that InPlacePreferred alone can still recreate a Pod.
	// +optional
	// +listType=set
	AllowedUpdateStrategies []RightsizingUpdateStrategy `json:"allowedUpdateStrategies,omitempty"`

	// MaxReplicas is the upper limit on any WorkloadClass's autoscaling replicas.max. Unset means no limit.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxReplicas *int32 `json:"maxReplicas,omitempty"`

	// AllowedAutoscalingProfiles lists the autoscaling profiles that WorkloadClasses may use. Empty allows all
	// profiles.
	// +optional
	// +listType=set
	AllowedAutoscalingProfiles []AutoscalingProfile `json:"allowedAutoscalingProfiles,omitempty"`

	// AllowedMetricTypes lists the HorizontalPodAutoscaler metric types that WorkloadClasses may use. Empty allows
	// all metric types. Object is not listed, because WorkloadClasses never allow Object metrics.
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:Enum=Pods;Resource;ContainerResource;External
	AllowedMetricTypes []autoscalingv2.MetricSourceType `json:"allowedMetricTypes,omitempty"`

	// ContainerBounds is the widest per-container range that rightsizing may use. A WorkloadClass's rightsizing
	// bounds must sit inside it, and it applies where a WorkloadClass sets none. Unset means no limit.
	// +optional
	ContainerBounds *ContainerBounds `json:"containerBounds,omitempty"`
}

// Disruption defines the constraints within which WorkloadClasses can set disruption policies.
type Disruption struct {
	// DaysOfWeek specifies days on which disruption can happen (Monday-Sunday).
	// +optional
	DaysOfWeek []string `json:"daysOfWeek,omitempty"`

	// MaxAllowedWindows sets the limit of how many windows workload owners can set.
	// This avoid complications where windows are too short or cases where there could be too many disruptions to workloads.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxAllowedWindows int32 `json:"maxAllowedWindows,omitempty"`

	// MaxNonDisruptionDurationDays is the limit for how long workload owners can go without having an open maintenance window.
	// +kubebuilder:validation:Minimum=1
	MaxNonDisruptionDurationDays int32 `json:"maxNonDisruptionDurationDays"`

	// EnforcedDisruptionTimeoutSeconds is deprecated and currently a no-op.
	// It is kept for v1 CRD compatibility with existing manifests and will be removed in a future API version.
	//
	// Deprecated: This field is unused and has no effect.
	// +optional
	// +kubebuilder:validation:Maximum=3600
	EnforcedDisruptionTimeoutSeconds int32 `json:"enforcedDisruptionTimeoutSeconds,omitempty"`

	// EmergencyOverride enables a cluster-wide emergency override that bypasses disruption
	// constraints and opens Per-Pod PDBs for all WorkloadClasses immediately.
	// Note: because the admission webhooks run with failurePolicy: Fail, this flag can only be
	// toggled while the controller-manager is healthy; if it is unavailable, delete the
	// ValidatingWebhookConfiguration and any closed managed PodDisruptionBudgets directly.
	// +optional
	EmergencyOverride bool `json:"emergencyOverride,omitempty"`

	// UserPDBPolicy defines optional controls over user-authored PodDisruptionBudgets to detect or block
	// misconfigurations such as zero-disruption budgets and overlapping selectors.
	// +optional
	UserPDBPolicy *UserPDBPolicy `json:"userPDBPolicy,omitempty"`
}

// PluginConstraints defines guardrail constraints grouped by plugin optimization intent.
type PluginConstraints struct {
	// Placement holds the list of plugin constraints for workload placement.
	// +optional
	// +listType=map
	// +listMapKey=name
	Placement []PluginConstraint `json:"placement,omitempty"`
}

// PluginConstraint defines constraints for a specific plugin controller.
type PluginConstraint struct {
	// Name identifies the target plugin controller (e.g., "gke-spot-placement").
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// AllowedConfigTemplate optionally specifies a policy template name (e.g., "K8sAllowedSpotRatio").
	// +optional
	AllowedConfigTemplate string `json:"allowedConfigTemplate,omitempty"`

	// Parameters holds plugin-specific guardrail parameters as an arbitrary JSON/YAML object.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Parameters *apiextensionsv1.JSON `json:"parameters,omitempty"`
}

// WorkloadClassGuardrailSpec defines the desired state of WorkloadClassGuardrail.
type WorkloadClassGuardrailSpec struct {
	// Constraints defines the core cloud-agnostic guardrails for WorkloadClasses.
	// +required
	Constraints Constraints `json:"constraints"`

	// PluginConstraints defines guardrail constraints grouped by plugin optimization intent.
	// +optional
	PluginConstraints *PluginConstraints `json:"pluginConstraints,omitempty"`
}

// WorkloadClassGuardrailStatus defines the observed state of WorkloadClassGuardrail.
type WorkloadClassGuardrailStatus struct {
	// Conditions represent the latest observed state of the WorkloadClassGuardrail resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// WorkloadClassGuardrail is the Schema for the workloadclassguardrails API
type WorkloadClassGuardrail struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of WorkloadClassGuardrail
	// +required
	Spec WorkloadClassGuardrailSpec `json:"spec"`

	// status defines the observed state of WorkloadClassGuardrail
	// +optional
	Status WorkloadClassGuardrailStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// WorkloadClassGuardrailList contains a list of WorkloadClassGuardrail
type WorkloadClassGuardrailList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []WorkloadClassGuardrail `json:"items"`
}

func init() {
	SchemeBuilder.Register(&WorkloadClassGuardrail{}, &WorkloadClassGuardrailList{})
}
