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
	"context"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	workloadsv1alpha1 "sigs.k8s.io/workload-class/api/v1alpha1"
)

func TestBestMatchWorkloadClass(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := workloadsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	older := newMatchWC("older", now.Add(-time.Hour), matchLabels(matchKeyA, matchValA))
	newer := newMatchWC("newer", now, matchLabels(matchKeyA, matchValA))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: matchNamespace, Labels: map[string]string{matchKeyA: matchValA}}}
	for _, tc := range []struct {
		name     string
		enforced string
		want     string
	}{
		{name: "oldest selector wins", want: older.Name},
		{name: "namespace overrides selector", enforced: newer.Name, want: newer.Name},
		{name: "missing enforced class suppresses selectors", enforced: "missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: matchNamespace, Labels: map[string]string{workloadsv1alpha1.EnforcedWorkloadClassLabel: tc.enforced},
			}}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, newer, older).Build()
			got, err := BestMatchWorkloadClass(t.Context(), c, pod)
			if err != nil {
				t.Fatal(err)
			}
			var name string
			if got != nil {
				name = got.Name
			}
			if name != tc.want {
				t.Errorf("BestMatchWorkloadClass() = %q, want %q", name, tc.want)
			}
		})
	}
}

func TestGovernedPods(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := workloadsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	pod := func(name string, kv ...string) *corev1.Pod {
		l := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			l[kv[i]] = kv[i+1]
		}
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: matchNamespace, Labels: l}}
	}
	enforcingNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: matchNamespace, Labels: map[string]string{workloadsv1alpha1.EnforcedWorkloadClassLabel: "enforced"},
	}}

	// older selects every app=a Pod; newer selects app=a,tier=b Pods, which older already governs.
	older := newMatchWC("older", now.Add(-time.Hour), matchLabels(matchKeyA, matchValA))
	newer := newMatchWC("newer", now, matchLabels(matchKeyA, matchValA, matchKeyB, matchValB))
	disjoint := newMatchWC("disjoint", now, matchLabels(matchKeyB, matchValB))
	enforced := newMatchWC("enforced", now, matchLabels(matchKeyA, "unused"))
	nilSelector := newMatchWC("nil-selector", now, nil)

	podA := pod("pod-a", matchKeyA, matchValA)
	podAB := pod("pod-ab", matchKeyA, matchValA, matchKeyB, matchValB)
	podB := pod("pod-b", matchKeyB, matchValB)
	podOther := pod("pod-other", matchKeyA, "other")

	testCases := []struct {
		name string
		objs []client.Object
		wc   *workloadsv1alpha1.WorkloadClass
		want []string
	}{
		{
			name: "older_overlapping_class_keeps_its_pods",
			objs: []client.Object{older, newer, podA, podAB, podB},
			wc:   older,
			want: []string{"pod-a", "pod-ab"},
		},
		{
			name: "pods_governed_by_older_overlapping_class_are_dropped",
			objs: []client.Object{older, newer, podA, podAB, podB},
			wc:   newer,
			want: nil,
		},
		{
			name: "only_overlapping_pods_are_dropped",
			objs: []client.Object{older, disjoint, podA, podAB, podB},
			wc:   disjoint,
			// pod-ab matches both, and older wins; pod-b only matches disjoint.
			want: []string{"pod-b"},
		},
		{
			name: "wc_absent_from_cache_is_still_a_candidate",
			objs: []client.Object{podA, podAB, podOther},
			wc:   older,
			want: []string{"pod-a", "pod-ab"},
		},
		{
			name: "wc_absent_from_cache_still_loses_to_older_cached_class",
			objs: []client.Object{older, podA, podAB},
			wc:   newer,
			want: nil,
		},
		{
			name: "nil_selector_governs_no_pods",
			objs: []client.Object{nilSelector, podA},
			wc:   nilSelector,
			want: nil,
		},
		{
			name: "enforced_class_governs_every_pod_in_the_namespace",
			objs: []client.Object{enforcingNamespace, enforced, older, podA, podB, podOther},
			wc:   enforced,
			want: []string{"pod-a", "pod-b", "pod-other"},
		},
		{
			name: "other_classes_govern_no_pods_in_an_enforcing_namespace",
			objs: []client.Object{enforcingNamespace, enforced, older, podA},
			wc:   older,
			want: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.objs...).Build()
			got, err := GovernedPods(context.Background(), c, tc.wc)
			if err != nil {
				t.Fatalf("GovernedPods() returned unexpected error: %v", err)
			}
			names := make([]string, 0, len(got))
			for _, p := range got {
				names = append(names, p.Name)
			}
			slices.Sort(names)
			if !slices.Equal(names, tc.want) {
				t.Errorf("GovernedPods(%s) = %v, want %v", tc.wc.Name, names, tc.want)
			}
		})
	}
}
