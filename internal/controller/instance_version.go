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
	"fmt"
	"maps"
	"regexp"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// firebirdVersionLabelKey labels the objects Kubebird generates for an
// Instance with the version the running Firebird server reports (see
// reconcileFirebirdVersion), once it's known.
const firebirdVersionLabelKey = "kubebird.github.io/firebird-version"

// serverVersionPattern extracts the "<major>.<minor>.<patch>" engine
// version from fbsvcmgr's -info_server_version output, e.g. "3.0.14"
// from "Server version: LI-V3.0.14.33856 Firebird 3.0" — the same value
// rdb$get_context('SYSTEM', 'ENGINE_VERSION') returns, confirmed against
// both the 3.0.14 and 4.0.3 images. Digits and dots only, so it's always
// a valid label value.
var serverVersionPattern = regexp.MustCompile(`-V([0-9]+\.[0-9]+\.[0-9]+)`)

// parseServerVersion returns the engine version found in fbsvcmgr's
// -info_server_version output.
func parseServerVersion(output string) (string, error) {
	m := serverVersionPattern.FindStringSubmatch(output)
	if m == nil {
		return "", fmt.Errorf("no server version found in %q", output)
	}
	return m[1], nil
}

// withFirebirdVersionLabel returns a copy of labels with
// firebirdVersionLabelKey added when status.firebirdVersion is known. Only
// ever applied to object metadata — never to a selector, nor to the
// StatefulSet's pod template, where a change would restart the pod as
// soon as the version is first detected; the Firebird pod is labelled
// directly by reconcileFirebirdVersion instead.
func withFirebirdVersionLabel(instance *kubebirdv1.Instance, labels map[string]string) map[string]string {
	out := maps.Clone(labels)
	if instance.Status.FirebirdVersion != "" {
		out[firebirdVersionLabelKey] = instance.Status.FirebirdVersion
	}
	return out
}

// syncFirebirdVersionLabel patches obj's firebirdVersionLabelKey label to
// status.firebirdVersion when it differs. Used for the objects Kubebird
// only creates and never otherwise updates — the PVCs and the SYSDBA
// Secret — which, being never owner-referenced, also outlive the Instance:
// after a recreate with a new spec.version they keep the old label until
// the new server's version is detected, then follow it here. A label is
// never removed while the version is still unknown.
func (r *InstanceReconciler) syncFirebirdVersionLabel(ctx context.Context, instance *kubebirdv1.Instance, obj client.Object) error {
	version := instance.Status.FirebirdVersion
	if version == "" || obj.GetLabels()[firebirdVersionLabelKey] == version {
		return nil
	}
	patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[firebirdVersionLabelKey] = version
	obj.SetLabels(labels)
	return r.Patch(ctx, obj, patch)
}

// reconcileFirebirdVersion asks the running Firebird server for its
// version via the Services API (fbsvcmgr -info_server_version, which,
// unlike a SQL query, needs no database to connect to — the security
// database can't be opened while the server holds it, and spec.databases
// may be empty), labels the Firebird pod with it, and records it in
// status.firebirdVersion, from which the next reconcile labels every
// other generated object (withFirebirdVersionLabel, plus
// syncFirebirdVersionLabel for the PVCs and the SYSDBA Secret). The pod's own label
// doubles as the "already detected" marker: a pod recreated by the
// StatefulSet controller (e.g. after spec.version changed) comes back
// without it, so the version is re-detected exactly once per server pod.
func (r *InstanceReconciler) reconcileFirebirdVersion(ctx context.Context, instance *kubebirdv1.Instance) error {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: firebirdPodName(instance)}, pod); err != nil {
		return fmt.Errorf("failed to get Firebird pod: %w", err)
	}

	if pod.Labels[firebirdVersionLabelKey] == "" {
		password, err := r.sysdbaPassword(ctx, instance)
		if err != nil {
			return err
		}
		if err := r.detectPodFirebirdVersion(ctx, instance, pod, password); err != nil {
			return err
		}
	}
	version := pod.Labels[firebirdVersionLabelKey]

	if instance.Status.FirebirdVersion == version {
		return nil
	}
	instance.Status.FirebirdVersion = version
	return r.Status().Update(ctx, instance)
}

// detectPodFirebirdVersion asks the Firebird server in pod for its version
// (see reconcileFirebirdVersion) and labels the pod with it.
func (r *InstanceReconciler) detectPodFirebirdVersion(ctx context.Context, instance *kubebirdv1.Instance,
	pod *corev1.Pod, password string) error {
	output, err := r.execInPodWithSecrets(ctx, instance.Namespace, pod.Name, "",
		serviceManagerCommand(password, "-info_server_version")...)
	if err != nil {
		return fmt.Errorf("failed to query the Firebird server version of pod %s: %w", pod.Name, err)
	}
	version, err := parseServerVersion(output)
	if err != nil {
		return fmt.Errorf("failed to parse the Firebird server version of pod %s: %w", pod.Name, err)
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	pod.Labels[firebirdVersionLabelKey] = version
	if err := r.Patch(ctx, pod, patch); err != nil {
		return fmt.Errorf("failed to label pod %s with its Firebird version: %w", pod.Name, err)
	}
	logf.FromContext(ctx).Info("Detected Firebird server version", "pod", pod.Name, "version", version)
	return nil
}

// labelReplicaVersions labels every ready replica pod not labelled yet with
// the version its own server reports, the way reconcileFirebirdVersion
// labels the primary's: once per pod, a recreated one (e.g. rolled onto
// another release) coming back without it. Only ready replicas are asked:
// they're seeded, so they hold the primary's security database and SYSDBA's
// password. Best effort: a failure is logged, and retried on the next
// reconcile, without holding up seeding or a rollout.
func (r *InstanceReconciler) labelReplicaVersions(ctx context.Context, instance *kubebirdv1.Instance) {
	if instance.Status.Replication == nil {
		return
	}
	var password string
	for _, replica := range instance.Status.Replication.Replicas {
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil || seedPodStateOf(pod) != seedPodServing || !podReady(pod) ||
			pod.Labels[firebirdVersionLabelKey] != "" {
			continue
		}
		if password == "" {
			if password, err = r.sysdbaPassword(ctx, instance); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to read the SYSDBA password to detect the replicas' Firebird version")
				return
			}
		}
		if err := r.detectPodFirebirdVersion(ctx, instance, pod, password); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to label replica pod with its Firebird version", "pod", pod.Name)
		}
	}
}
