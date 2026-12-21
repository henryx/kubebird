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
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func testAntiAffinity(instanceName string) *corev1.Affinity {
	return &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
				Weight: 100,
				PodAffinityTerm: corev1.PodAffinityTerm{
					TopologyKey:   "kubernetes.io/hostname",
					LabelSelector: &metav1.LabelSelector{MatchLabels: firebirdPodSelector(instanceName)},
				},
			}},
		},
	}
}

func TestMutateStatefulSetAffinity(t *testing.T) {
	instance := versionTestInstance("")
	instance.Spec.Affinity = testAntiAffinity(instance.Name)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: sysdbaSecretRefName(instance), Namespace: instance.Namespace},
		Data:       map[string][]byte{sysdbaSecretPasswordKey: []byte("secret")},
	}
	c := versionTestClient(t, secret)
	r := &InstanceReconciler{Client: c, Scheme: c.Scheme()}

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
	if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(sts.Spec.Template.Spec.Affinity, instance.Spec.Affinity) {
		t.Errorf("pod template affinity = %+v, want %+v", sts.Spec.Template.Spec.Affinity, instance.Spec.Affinity)
	}
	if sts.Spec.Template.Spec.Affinity == instance.Spec.Affinity {
		t.Error("pod template affinity shares the Instance's pointer instead of a copy")
	}

	// Removing spec.affinity removes it from the pod template.
	instance.Spec.Affinity = nil
	if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
		t.Fatal(err)
	}
	if sts.Spec.Template.Spec.Affinity != nil {
		t.Errorf("pod template affinity = %+v after removing spec.affinity, want none", sts.Spec.Template.Spec.Affinity)
	}
}
