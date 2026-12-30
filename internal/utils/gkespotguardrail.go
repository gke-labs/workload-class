/*
Copyright 2026 The Kubernetes Authors.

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
	"bytes"
	"encoding/json"
	"errors"
	"io"

	gkev1 "github.com/gke-labs/workload-class/api/v1"
)

// ParseGKESpotGuardrailParameters strictly decodes raw "gke-spot-placement" guardrail
// parameters (PluginConstraint.Parameters.Raw) into GKESpotGuardrailParameters.
//
// Unknown fields are rejected, as are payloads that are not a single JSON object (including `null`
// and trailing data after the object). No defaults are applied: omitted fields are left at their
// zero values ("" or nil) so callers can distinguish "omitted" (no restriction) from an
// explicitly set value, which matters when aggregating constraints across multiple guardrails.
// Field values are not validated here; see ValidatePlacementConstraints.
func ParseGKESpotGuardrailParameters(raw []byte) (*gkev1.GKESpotGuardrailParameters, error) {
	if trimmed := bytes.TrimSpace(raw); len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("parameters must be a JSON object")
	}
	params := &gkev1.GKESpotGuardrailParameters{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(params); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("parameters must contain a single JSON object")
	}
	return params, nil
}
