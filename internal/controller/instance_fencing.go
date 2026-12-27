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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
	"github.com/henryx/kubebird/internal/fence"
)

// Fencing (docs/design/replication.md, "Fencing in the primary's pod"):
// with failover enabled, the primary's pod carries the fencing sidecar,
// and its server runs under internal/fence's wrapper, only while the
// sidecar renews the "<name>-primary" Lease. The operator alone says which
// member holds it. Each replica's pod carries the sidecar too, to confirm
// the primary while the API server can't be reached ("The failsafe in the
// pods").
const (
	// primaryLeaseSuffix names the Lease, "<name>-primary".
	primaryLeaseSuffix = "-primary"
	// firebirdServiceAccountSuffix names the members' ServiceAccount and
	// the Role and RoleBinding giving it their Leases, "<name>-firebird".
	firebirdServiceAccountSuffix = "-firebird"

	fenceContainerName    = "fence"
	fencePermitVolumeName = "fence-permit"
	fenceTokenVolumeName  = "fence-token"
	// failsafeSuffix names the Secret holding the failsafe's key and
	// replicas, "<name>-fence", and failsafeVolumeName its volume.
	failsafeSuffix     = "-fence"
	failsafeVolumeName = "fence-failsafe"
	// failsafeKeyBytes is how long a generated key is, before hex.
	failsafeKeyBytes = 32
	podUIDEnvName    = "POD_UID"
	// serviceAccountMountPath is where client-go looks for the token.
	serviceAccountMountPath = "/var/run/secrets/kubernetes.io/serviceaccount"
	// fenceUser is the distroless image's nonroot user.
	fenceUser = 65532

	fencedLivenessTimeoutSeconds = 5
)

// primaryLeaseName returns the name of the Lease the primary renews.
func primaryLeaseName(instance *kubebirdv1.Instance) string {
	return instance.Name + primaryLeaseSuffix
}

// firebirdServiceAccountName returns the name of the members'
// ServiceAccount, and of its Role and RoleBinding.
func firebirdServiceAccountName(instance *kubebirdv1.Instance) string {
	return instance.Name + firebirdServiceAccountSuffix
}

// fencingEnabled reports whether the primary is fenced: with failover
// enabled, except a legacy instance's primary, never promoted from while
// it runs (it's held, then deleted, by the move onto member names).
func fencingEnabled(instance *kubebirdv1.Instance) bool {
	return failoverEnabled(instance) && !legacyMember(instance, primaryMemberName(instance))
}

// fenceImage returns the sidecar's image.
func (r *InstanceReconciler) fenceImage() string {
	if r.FenceImage != "" {
		return r.FenceImage
	}
	return fence.DefaultImage
}

// addFencingToPodTemplate runs the primary's server under the wrapper, and
// adds the sidecar as the first init container, with restartPolicy Always:
// it renews the Lease through the other init containers' holds, and stops
// after the server. Only the sidecar gets the ServiceAccount's token.
func addFencingToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance, image string) {
	spec := &sts.Spec.Template.Spec
	// The API server copies serviceAccountName into the deprecated field,
	// and back when only the former is cleared.
	spec.ServiceAccountName, spec.DeprecatedServiceAccount, spec.AutomountServiceAccountToken = "", "", nil
	if !fencingEnabled(instance) {
		if proxyEnabled(instance) {
			spec.InitContainers = append([]corev1.Container{proxySidecar(instance, image)}, spec.InitContainers...)
		}
		return
	}

	permit := corev1.VolumeMount{Name: fencePermitVolumeName, MountPath: fence.PermitDir}
	server := &spec.Containers[0]
	server.Command = fence.WrapperCommand()
	server.LivenessProbe.ProbeHandler = corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: fence.LivenessCommand(firebirdPort)}}
	server.LivenessProbe.TimeoutSeconds = fencedLivenessTimeoutSeconds
	readOnlyPermit := permit
	readOnlyPermit.ReadOnly = true
	server.VolumeMounts = append(server.VolumeMounts, readOnlyPermit)

	sidecar := fenceSidecar(sts, instance, image, "-lease="+primaryLeaseName(instance))
	sidecar.VolumeMounts = append(sidecar.VolumeMounts, permit)
	if proxyEnabled(instance) {
		sidecar.Args = append(sidecar.Args, proxyArg(instance))
	}
	addFenceSidecar(spec, instance, sidecar)

	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: fencePermitVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
}

// proxyEnabled reports whether the primary's replication goes through the
// sidecar's proxy: in sync mode, where commits wait for the replicas.
func proxyEnabled(instance *kubebirdv1.Instance) bool {
	return replicationEnabled(instance) && !asyncReplication(instance)
}

// proxyArg is the same whatever the replicas, so scaling doesn't restart
// the primary.
func proxyArg(instance *kubebirdv1.Instance) string {
	return fmt.Sprintf("-proxy=%s-%%d-0.%s.%s.svc:%d", instance.Name, membersServiceName(instance), instance.Namespace, firebirdPort)
}

// proxySidecar returns the sidecar of a primary without fencing: only the
// proxy, with no Lease to renew and so no token.
func proxySidecar(instance *kubebirdv1.Instance, image string) corev1.Container {
	return corev1.Container{
		Name:            fenceContainerName,
		Image:           image,
		Args:            []string{proxyArg(instance)},
		RestartPolicy:   ptr.To(corev1.ContainerRestartPolicyAlways),
		SecurityContext: fenceSecurityContext(),
	}
}

// addFenceSidecar puts the sidecar first in the pod, run as the instance's
// ServiceAccount, with the token and failsafe volumes it mounts.
func addFenceSidecar(spec *corev1.PodSpec, instance *kubebirdv1.Instance, sidecar corev1.Container) {
	spec.ServiceAccountName = firebirdServiceAccountName(instance)
	spec.DeprecatedServiceAccount = spec.ServiceAccountName
	spec.AutomountServiceAccountToken = ptr.To(false)
	spec.InitContainers = append([]corev1.Container{sidecar}, spec.InitContainers...)
	spec.Volumes = append(spec.Volumes,
		corev1.Volume{Name: failsafeVolumeName, VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: failsafeSecretName(instance)},
		}},
		corev1.Volume{Name: fenceTokenVolumeName, VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
				{ConfigMap: &corev1.ConfigMapProjection{
					LocalObjectReference: corev1.LocalObjectReference{Name: "kube-root-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
				}},
			},
		}}})
}

// addFailsafeToReplicaPodTemplate adds the sidecar to a replica's pod, as
// its first init container, so it confirms the primary even while the
// replica is held for its seed, and renews the replica's own Lease.
func addFailsafeToReplicaPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance, image string) {
	spec := &sts.Spec.Template.Spec
	spec.ServiceAccountName, spec.DeprecatedServiceAccount, spec.AutomountServiceAccountToken = "", "", nil
	if !fencingEnabled(instance) {
		return
	}
	sidecar := fenceSidecar(sts, instance, image, fmt.Sprintf("-listen=:%d", fence.FailsafePort))
	sidecar.Ports = []corev1.ContainerPort{{Name: fenceContainerName, ContainerPort: fence.FailsafePort}}
	sidecar.Env = []corev1.EnvVar{{
		Name:      podUIDEnvName,
		ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.uid"}},
	}}
	addFenceSidecar(spec, instance, sidecar)
}

// fenceSidecar returns sts's sidecar in the given role, with the token and
// the failsafe's Secret mounted.
func fenceSidecar(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance, image, role string) corev1.Container {
	return corev1.Container{
		Name:  fenceContainerName,
		Image: image,
		Args: []string{
			"-namespace=" + instance.Namespace,
			"-member=" + sts.Name,
			role,
			"-failsafe=" + fence.FailsafeDir,
		},
		RestartPolicy:   ptr.To(corev1.ContainerRestartPolicyAlways),
		SecurityContext: fenceSecurityContext(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: failsafeVolumeName, MountPath: fence.FailsafeDir, ReadOnly: true},
			{Name: fenceTokenVolumeName, MountPath: serviceAccountMountPath, ReadOnly: true},
		},
	}
}

func fenceSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		RunAsUser:                ptr.To(int64(fenceUser)),
		RunAsNonRoot:             ptr.To(true),
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// failsafeSecretName returns the name of the failsafe's Secret.
func failsafeSecretName(instance *kubebirdv1.Instance) string {
	return instance.Name + failsafeSuffix
}

// failsafePeers lists every replica the primary must ask, one
// "<member> <host:port>" line each: the ones not seeded yet too, since any
// of them left out could be promoted while the primary serves.
func failsafePeers(instance *kubebirdv1.Instance) string {
	var peers strings.Builder
	for _, member := range replicaMembers(instance) {
		fmt.Fprintf(&peers, "%s %s.%s.%s.svc:%d\n", member, memberPodName(member), membersServiceName(instance),
			instance.Namespace, fence.FailsafePort)
	}
	return peers.String()
}

// reconcileFailsafeSecret keeps the failsafe's Secret: the replicas, and a
// key generated once, replaced only when missing or too short. Deleting
// the Secret rotates the key: until every pod has the new one mounted, a
// minute or so, replicas don't confirm.
func (r *InstanceReconciler) reconcileFailsafeSecret(ctx context.Context, instance *kubebirdv1.Instance) error {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: failsafeSecretName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.Labels = labelsForInstance(instance.Name)
		key := secret.Data[fence.FailsafeKeyFile]
		if len(key) < fence.MinKeyBytes {
			random := make([]byte, failsafeKeyBytes)
			if _, err := rand.Read(random); err != nil {
				return err
			}
			key = []byte(hex.EncodeToString(random))
		}
		secret.Data = map[string][]byte{
			fence.FailsafeKeyFile:   key,
			fence.FailsafePeersFile: []byte(failsafePeers(instance)),
		}
		return controllerutil.SetControllerReference(instance, secret, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile the failsafe Secret: %w", err)
	}
	return nil
}

// reconcileFencing ensures what the members' pods need before they start:
// their ServiceAccount, allowed to get and update the instance's Leases
// and nothing else, the failsafe's Secret, the primary's Lease, held by
// the primary, and a Lease per member (reconcileMemberLeases).
func (r *InstanceReconciler) reconcileFencing(ctx context.Context, instance *kubebirdv1.Instance) error {
	if !fencingEnabled(instance) {
		return nil
	}
	name := firebirdServiceAccountName(instance)
	members := append([]string{primaryMemberName(instance)}, replicaMembers(instance)...)
	meta := metav1.ObjectMeta{Name: name, Namespace: instance.Namespace}

	account := &corev1.ServiceAccount{ObjectMeta: meta}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, account, func() error {
		account.Labels = labelsForInstance(instance.Name)
		account.AutomountServiceAccountToken = ptr.To(false)
		return controllerutil.SetControllerReference(instance, account, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile the Firebird ServiceAccount: %w", err)
	}
	role := &rbacv1.Role{ObjectMeta: meta}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, role, func() error {
		role.Labels = labelsForInstance(instance.Name)
		role.Rules = []rbacv1.PolicyRule{{
			APIGroups:     []string{coordinationv1.GroupName},
			Resources:     []string{"leases"},
			ResourceNames: append([]string{primaryLeaseName(instance)}, members...),
			Verbs:         []string{"get", "update"},
		}}
		return controllerutil.SetControllerReference(instance, role, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile the Firebird Role: %w", err)
	}
	binding := &rbacv1.RoleBinding{ObjectMeta: meta}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, binding, func() error {
		binding.Labels = labelsForInstance(instance.Name)
		if binding.CreationTimestamp.IsZero() {
			// Immutable.
			binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}
		}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: instance.Namespace}}
		return controllerutil.SetControllerReference(instance, binding, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile the Firebird RoleBinding: %w", err)
	}
	if err := r.reconcileFailsafeSecret(ctx, instance); err != nil {
		return err
	}
	if err := r.reconcileLease(ctx, instance, primaryLeaseName(instance), labelsForInstance(instance.Name),
		primaryMemberName(instance)); err != nil {
		return err
	}
	return r.reconcileMemberLeases(ctx, instance, members)
}

// reconcileMemberLeases keeps one Lease per member, named after it and
// renewed by its sidecar whatever its role: the operator sees by it that
// the member's node reaches the API server, which a fenced old primary's
// readiness never tells. The Leases of members gone are deleted.
func (r *InstanceReconciler) reconcileMemberLeases(ctx context.Context, instance *kubebirdv1.Instance, members []string) error {
	for _, member := range members {
		labels := labelsForInstance(instance.Name)
		labels[memberLabelKey] = member
		if err := r.reconcileLease(ctx, instance, member, labels, member); err != nil {
			return err
		}
	}
	var leases coordinationv1.LeaseList
	if err := r.List(ctx, &leases, client.InNamespace(instance.Namespace), client.MatchingLabels{instanceLabelKey: instance.Name},
		client.HasLabels{memberLabelKey}); err != nil {
		return fmt.Errorf("failed to list the members' Leases: %w", err)
	}
	for i := range leases.Items {
		lease := &leases.Items[i]
		if slices.Contains(members, lease.Name) || !metav1.IsControlledBy(lease, instance) {
			continue
		}
		if err := r.Delete(ctx, lease); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete the Lease of member %s: %w", lease.Name, err)
		}
	}
	return nil
}

// reconcileLease creates the Lease name, or moves it to holder. A sidecar
// renews it every few seconds, so the holder is patched, whatever the
// Lease's version: an update would keep conflicting with the renewals. The
// sidecar's next one conflicts instead, and it reads the holder again.
func (r *InstanceReconciler) reconcileLease(ctx context.Context, instance *kubebirdv1.Instance, name string,
	labels map[string]string, holder string) error {
	lease := &coordinationv1.Lease{}
	err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, lease)
	if apierrors.IsNotFound(err) {
		lease = &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: instance.Namespace, Labels: labels},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder},
		}
		if err := controllerutil.SetControllerReference(instance, lease, r.Scheme); err != nil {
			return err
		}
		if err := r.Create(ctx, lease); err != nil {
			return fmt.Errorf("failed to create the Lease %s: %w", name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to get the Lease %s: %w", name, err)
	}
	from := ptr.Deref(lease.Spec.HolderIdentity, "")
	if from == holder {
		return nil
	}
	base := lease.DeepCopy()
	lease.Spec.HolderIdentity = &holder
	if err := r.Patch(ctx, lease, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to move the Lease %s to %s: %w", name, holder, err)
	}
	logf.FromContext(ctx).Info("Moved the Lease", "lease", name, "from", from, "to", holder)
	return nil
}

// releaseFencing deletes reconcileFencing's objects once the primary runs
// without the sidecar (rolledOut): deleting the Lease earlier would fence
// a primary still running with it.
func (r *InstanceReconciler) releaseFencing(ctx context.Context, instance *kubebirdv1.Instance, rolledOut bool) error {
	if fencingEnabled(instance) || !rolledOut {
		return nil
	}
	if err := r.reconcileMemberLeases(ctx, instance, nil); err != nil {
		return err
	}
	meta := metav1.ObjectMeta{Name: firebirdServiceAccountName(instance), Namespace: instance.Namespace}
	for _, obj := range []client.Object{
		&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: primaryLeaseName(instance), Namespace: instance.Namespace}},
		&rbacv1.RoleBinding{ObjectMeta: meta},
		&rbacv1.Role{ObjectMeta: meta},
		&corev1.ServiceAccount{ObjectMeta: meta},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: failsafeSecretName(instance), Namespace: instance.Namespace}},
	} {
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("failed to get %T %s: %w", obj, obj.GetName(), err)
		}
		if !metav1.IsControlledBy(obj, instance) {
			continue
		}
		if err := r.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete %T %s: %w", obj, obj.GetName(), err)
		}
	}
	return nil
}

// leaseHolderChanged ignores the Lease's renewals, so only a holder that
// changed, or the Lease's deletion, triggers a reconcile, which puts it
// back: either stops the primary's server.
func leaseHolderChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, ok := e.ObjectOld.(*coordinationv1.Lease)
			after, okAfter := e.ObjectNew.(*coordinationv1.Lease)
			return ok && okAfter &&
				ptr.Deref(before.Spec.HolderIdentity, "") != ptr.Deref(after.Spec.HolderIdentity, "")
		},
	}
}
