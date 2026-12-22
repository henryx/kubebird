/*
Copyright 2026 Enrico Bianchi.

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

package controller

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// TestRoleLabels checks the role label: in each StatefulSet's pod template,
// never in its immutable selector, and what the "<name>" and "<name>-ro"
// Services select on, each matching only its own role's pods.
func TestRoleLabels(t *testing.T) {
	instance := replicaTestInstance(2)
	r := replicationTestReconciler(t, instance)

	primary := replicationTestStatefulSet(t, r, instance)
	replica := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaMember, Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(replica, instance, primary); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sts  *appsv1.StatefulSet
		role string
	}{{primary, rolePrimary}, {replica, roleReplica}} {
		if got := c.sts.Spec.Template.Labels[roleLabelKey]; got != c.role {
			t.Errorf("%s pod template role = %q, want %q", c.sts.Name, got, c.role)
		}
		if _, ok := c.sts.Spec.Selector.MatchLabels[roleLabelKey]; ok {
			t.Errorf("%s selector carries the role label: %v", c.sts.Name, c.sts.Spec.Selector.MatchLabels)
		}
		if got := c.sts.Labels[roleLabelKey]; got != "" {
			t.Errorf("%s carries the role label %q itself", c.sts.Name, got)
		}
	}

	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace}}
	if err := r.mutateService(svc, instance); err != nil {
		t.Fatal(err)
	}
	readOnly := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateReplicaReadOnlyService(readOnly, instance); err != nil {
		t.Fatal(err)
	}
	backupPod := labelsForInstance(instance.Name)
	for _, c := range []struct {
		name     string
		selector map[string]string
		match    map[string]string
		noMatch  []map[string]string
	}{
		{"<name>", svc.Spec.Selector, primary.Spec.Template.Labels,
			[]map[string]string{replica.Spec.Template.Labels, backupPod}},
		{"<name>-ro", readOnly.Spec.Selector, replica.Spec.Template.Labels,
			[]map[string]string{primary.Spec.Template.Labels, backupPod}},
	} {
		selector := labels.SelectorFromSet(c.selector)
		if c.selector[roleLabelKey] == "" {
			t.Errorf("%s Service selector %v doesn't select on the role", c.name, c.selector)
		}
		if !selector.Matches(labels.Set(c.match)) {
			t.Errorf("%s Service selector %v doesn't match its pods %v", c.name, c.selector, c.match)
		}
		for _, other := range c.noMatch {
			if selector.Matches(labels.Set(other)) {
				t.Errorf("%s Service selector %v matches %v", c.name, c.selector, other)
			}
		}
	}
}
