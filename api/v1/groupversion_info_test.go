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
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

func TestPluginScheme(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{GKESpotPlacementPolicyKind, GKESpotPlacementPolicyKind + "List"} {
		if !scheme.Recognizes(GroupVersion.WithKind(kind)) {
			t.Errorf("plugin scheme does not recognize %s", kind)
		}
	}
	for _, kind := range []string{"WorkloadClass", "WorkloadClassList", "WorkloadClassGuardrail", "WorkloadClassGuardrailList"} {
		if scheme.Recognizes(GroupVersion.WithKind(kind)) {
			t.Errorf("plugin scheme unexpectedly registers core kind %s", kind)
		}
	}
}
