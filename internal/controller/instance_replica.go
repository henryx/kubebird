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
	"path"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Replica side of replication (spec.replicas): one replica member per
// replica (replicaMembers), each a single-pod "<name>-<n>" StatefulSet of
// a read-only Firebird server on its own "<name>-<n>-data" PVC, reached by
// the primary through the headless "<name>-members" Service (see
// replicaHost) and by clients through "<name>-ro". A replica pod
// starts with the image's default security database and no database: it
// only serves once seeded from the primary
// (docs/design/replication-research.md, section 4), which
// replaces its security database with a replica of the primary's and
// writes replicaSeededMarker, the readiness probe's condition.
const (
	// replicaComponentValue is the replica pods' app.kubernetes.io/component
	// label, so firebirdPodSelector (the scheduled backups' pod affinity)
	// never matches them; the Services select on roleLabelKey.
	replicaComponentValue = "firebird-replica"

	// replicaDataVolumeName is the pod volume of a replica member's data
	// PVC ("<name>-<n>-data"), mounted where the primary mounts its own,
	// so every database keeps its path.
	replicaDataVolumeName = "data"

	// replicaAliasesSuffix names the replicas' databases.conf ConfigMap,
	// "<name>-replica-aliases".
	replicaAliasesSuffix = "-replica-aliases"

	// replicaReadOnlyServiceSuffix names the Service clients reach the
	// replicas on, "<name>-ro".
	replicaReadOnlyServiceSuffix = "-ro"

	// replicaSeededMarkerName, on a replica's data PVC, marks it seeded:
	// its readiness probe waits for it, so "<name>-ro" only routes to
	// replicas holding the primary's databases.
	replicaSeededMarkerName = ".kubebird-replica-seeded"

	replicaLivenessInitialDelaySeconds = 30
	replicaLivenessPeriodSeconds       = 10
	replicaLivenessFailureThreshold    = 6
	replicaReadinessPeriodSeconds      = 5
)

// replicaSeededMarker is replicaSeededMarkerName's path in a replica pod.
var replicaSeededMarker = path.Join(primaryDataMountPath, replicaSeededMarkerName)

// replicaReadOnlyServiceName returns the name of the replicas' client
// Service.
func replicaReadOnlyServiceName(instance *kubebirdv1.Instance) string {
	return instance.Name + replicaReadOnlyServiceSuffix
}

// replicaAliasesConfigMapName returns the name of the replicas'
// databases.conf ConfigMap.
func replicaAliasesConfigMapName(instance *kubebirdv1.Instance) string {
	return instance.Name + replicaAliasesSuffix
}

// replicaStorage returns each replica's data volume: replication.storage,
// else storage.primary.
func replicaStorage(instance *kubebirdv1.Instance) kubebirdv1.StorageVolumeSpec {
	if instance.Spec.Replication.Storage != nil {
		return *instance.Spec.Replication.Storage
	}
	return instance.Spec.Storage.Primary
}

// replicaSecurityDatabaseInitScript seeds a replica's security database
// from the image's default when it has none yet, like the primary's
// without a backup volume. The primary's replicated security database
// replaces it once the replica is seeded.
func replicaSecurityDatabaseInitScript(instance *kubebirdv1.Instance) string {
	return fmt.Sprintf("set -e\nif [ ! -f %[1]s ]; then\n\tcp %[2]s %[1]s\nfi\n",
		shellQuote(securityDatabasePath(instance)), shellQuote(securityDatabaseImageDefaultPath(instance)))
}

// mutateReplicaAliasesConfigMap populates the replicas' databases.conf:
// the primary's aliases, but with security.db reachable remotely, since
// the primary's sync_replica connects to the replica's security database
// over the network (confirmed against 4.0.3 and 5.0.4: refused otherwise).
func (r *InstanceReconciler) mutateReplicaAliasesConfigMap(cm *corev1.ConfigMap, instance *kubebirdv1.Instance) error {
	cm.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	cm.Data = map[string]string{aliasesConfigMapKey: aliasesConfig(instance, true)}
	return controllerutil.SetControllerReference(instance, cm, r.Scheme)
}

// mutateMembersService populates the headless "<name>-members" Service
// governing every member's StatefulSet, giving each member's pod the DNS
// name the primary's replication.conf uses for a replica. Not-ready pods
// are published too: a replica is reached while it's being seeded, before
// its readiness probe passes. It selects serverLabelKey, which doesn't
// change with the role.
func (r *InstanceReconciler) mutateMembersService(svc *corev1.Service, instance *kubebirdv1.Instance) error {
	svc.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	svc.Spec.ClusterIP = corev1.ClusterIPNone
	svc.Spec.PublishNotReadyAddresses = true
	selector := labelsForInstance(instance.Name)
	selector[serverLabelKey] = serverLabelValue
	svc.Spec.Selector = selector
	svc.Spec.Ports = []corev1.ServicePort{{
		Name:       containerName,
		Protocol:   corev1.ProtocolTCP,
		Port:       firebirdPort,
		TargetPort: intstr.FromInt32(firebirdPort),
	}}
	return controllerutil.SetControllerReference(instance, svc, r.Scheme)
}

// mutateReplicaReadOnlyService populates "<name>-ro", load-balancing
// clients across the ready (seeded) replicas, configured by
// replication.service with spec.service's defaults.
func (r *InstanceReconciler) mutateReplicaReadOnlyService(svc *corev1.Service, instance *kubebirdv1.Instance) error {
	svcType := instance.Spec.Replication.Service.Type
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}
	port := instance.Spec.Replication.Service.Port
	if port == 0 {
		port = firebirdPort
	}
	svc.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	svc.Spec.Type = svcType
	svc.Spec.Selector = replicaServiceSelector(instance.Name)
	svc.Spec.Ports = []corev1.ServicePort{{
		Name:       containerName,
		Protocol:   corev1.ProtocolTCP,
		Port:       port,
		TargetPort: intstr.FromInt32(firebirdPort),
	}}
	return controllerutil.SetControllerReference(instance, svc, r.Scheme)
}

// mutateReplicaStatefulSet populates a replica member's StatefulSet
// (sts.Name is the member). Unlike the primary's, its pod doesn't set
// FIREBIRD_ROOT_PASSWORD: the image's entrypoint exits 1 changing SYSDBA's
// password in a read-only replica security database (confirmed against
// 4.0.3 and 5.0.4), and SYSDBA's password reaches the replicas through the
// replicated security database instead. The selector and serviceName are
// immutable, so they're only set on creation (see memberSelector). Its
// update strategy is OnDelete: a change to the replicas' pod template
// reaches every member at once, and rollOutdatedReplicas restarts them one
// at a time, as a single StatefulSet's rolling update did. primary is the
// primary's StatefulSet, which a downgrade within a major version waits
// for (see replicaFirebirdVersion); nil when unknown.
func (r *InstanceReconciler) mutateReplicaStatefulSet(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance,
	primary *appsv1.StatefulSet) error {
	member := sts.Name
	labels := memberSelector(instance, member)
	// Read before anything changes the template (see replicaFirebirdVersion).
	image := firebirdImage(instance, replicaFirebirdVersion(instance, primary, sts))
	securityContext := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	dataMount := corev1.VolumeMount{Name: replicaDataVolumeName, MountPath: primaryDataMountPath}
	mounts := []corev1.VolumeMount{dataMount}
	if instance.Spec.Storage.Shadow != nil {
		// Every member carries its own shadows (replicaShadowFunction).
		mounts = append(mounts, corev1.VolumeMount{Name: shadowVolumeName, MountPath: shadowDataMountPath})
	}

	if sts.CreationTimestamp.IsZero() {
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		sts.Spec.ServiceName = membersServiceName(instance)
	}

	sts.Labels = withFirebirdVersionLabel(instance, labels)
	sts.Spec.Replicas = ptr.To(int32(1))
	sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType}
	sts.Spec.Template.Labels = memberPodLabels(instance, member, roleReplica)
	sts.Spec.Template.Spec.InitContainers = []corev1.Container{{
		Name:            securityDatabaseInitContainerName,
		Image:           image,
		SecurityContext: securityContext,
		Command:         []string{"sh", "-c", replicaSecurityDatabaseInitScript(instance)},
		VolumeMounts:    []corev1.VolumeMount{dataMount},
	}, {
		// Installs the primary's databases the operator copies in, then
		// lets the server start (see replicaSeedScript).
		Name:            replicaSeedContainerName,
		Image:           image,
		SecurityContext: securityContext,
		Command:         []string{"sh", "-c", replicaSeedScript(asyncReplication(instance))},
		Env:             []corev1.EnvVar{{Name: securityDatabaseEnvName, Value: securityDatabasePath(instance)}},
		VolumeMounts:    slices.Clone(mounts),
	}}
	sts.Spec.Template.Spec.Containers = []corev1.Container{{
		Name:            containerName,
		Image:           image,
		SecurityContext: securityContext,
		Ports:           []corev1.ContainerPort{{Name: containerName, ContainerPort: firebirdPort}},
		Env: []corev1.EnvVar{
			{Name: securityDatabaseEnvName, Value: securityDatabasePath(instance)},
		},
		VolumeMounts: append(slices.Clone(mounts),
			corev1.VolumeMount{Name: aliasesVolumeName, MountPath: aliasesMountPath, SubPath: aliasesMountFileName, ReadOnly: true}),
		LivenessProbe: &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(firebirdPort)}},
			InitialDelaySeconds: replicaLivenessInitialDelaySeconds,
			PeriodSeconds:       replicaLivenessPeriodSeconds,
			FailureThreshold:    replicaLivenessFailureThreshold,
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"test", "-f", replicaSeededMarker}}},
			PeriodSeconds: replicaReadinessPeriodSeconds,
		},
	}}
	sts.Spec.Template.Spec.Volumes = []corev1.Volume{{
		Name: replicaDataVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: memberDataPVCName(instance, member)},
		},
	}, {
		Name: aliasesVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: replicaAliasesConfigMapName(instance)},
			},
		},
	}}
	if instance.Spec.Storage.Shadow != nil {
		sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, corev1.Volume{
			Name: shadowVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: memberShadowPVCName(instance, member)},
			},
		})
	}
	addAsyncReplicationToReplicaPodTemplate(sts, instance)
	sts.Spec.Template.Spec.Affinity = instance.Spec.Affinity.DeepCopy()
	return controllerutil.SetControllerReference(instance, sts, r.Scheme)
}

// reconcileReplicas keeps the replica side in step with spec.replicas: one
// status.replication.replicas entry per replica member, Pending until
// seeded, each member's StatefulSet and data PVC, the Services and the
// aliases ConfigMap while it's greater than 0 (deleted once it's not, with
// the members' PVCs), restarts the replicas whose pod template changed
// (rollOutdatedReplicas), then drops the databases dropped on the primary from them
// (dropReplicaDatabases), rolls them onto another release with the primary
// (reconcileVersionRollout) and seeds them (reconcileReplicaSeed). primary
// is the primary's StatefulSet.
func (r *InstanceReconciler) reconcileReplicas(ctx context.Context, instance *kubebirdv1.Instance, primary *appsv1.StatefulSet) error {
	if !replicationEnabled(instance) {
		r.stopSeedRun(client.ObjectKeyFromObject(instance), "")
		return r.deleteReplicaResources(ctx, instance)
	}

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: replicaAliasesConfigMapName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		return r.mutateReplicaAliasesConfigMap(cm, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile replica aliases ConfigMap: %w", err)
	}
	headless := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: membersServiceName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, headless, func() error {
		return r.mutateMembersService(headless, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile members headless Service: %w", err)
	}
	readOnly := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaReadOnlyServiceName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, readOnly, func() error {
		return r.mutateReplicaReadOnlyService(readOnly, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile read-only Service: %w", err)
	}
	if err := r.syncReplicaStatuses(ctx, instance); err != nil {
		return err
	}
	members := replicaMembers(instance)
	if err := r.removeStaleMembers(ctx, instance, members); err != nil {
		return err
	}
	if err := r.fenceBeforeMajorChange(ctx, instance); err != nil {
		return err
	}
	replicas, err := r.reconcileReplicaMembers(ctx, instance, members, primary)
	if err != nil {
		return err
	}
	// Before the seed's step: a replica that missed changes is seeded in
	// full (see applyReplicationLogErrors).
	if err := r.reconcileReplicationLog(ctx, instance); err != nil {
		return err
	}
	if err := r.reconcileReplicaLogs(ctx, instance); err != nil {
		return err
	}
	if err := r.fenceFailedReplicas(ctx, instance); err != nil {
		return err
	}
	if err := r.detachUnreachableReplicas(ctx, instance); err != nil {
		return err
	}
	if err := r.dropReplicaDatabases(ctx, instance); err != nil {
		return err
	}
	r.labelReplicaVersions(ctx, instance)
	if err := r.reconcileVersionRollout(ctx, instance, primary, replicas); err != nil {
		return err
	}
	if err := r.rollOutdatedReplicas(ctx, instance, replicas); err != nil {
		return err
	}
	return r.reconcileReplicaSeed(ctx, instance, primary)
}

// reconcileReplicaMembers creates or updates every replica member's data
// PVC and StatefulSet, returning the StatefulSets in members' order.
func (r *InstanceReconciler) reconcileReplicaMembers(ctx context.Context, instance *kubebirdv1.Instance, members []string,
	primary *appsv1.StatefulSet) ([]*appsv1.StatefulSet, error) {
	replicas := make([]*appsv1.StatefulSet, 0, len(members))
	for _, member := range members {
		// A member removed then added back: its old PVC, still being
		// deleted, would never let the new pod start.
		pvc := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, client.ObjectKey{Name: memberDataPVCName(instance, member), Namespace: instance.Namespace}, pvc)
		if err == nil && pvc.DeletionTimestamp != nil {
			return nil, waiting("Waiting for the old data PVC of replica member %s to be deleted", member)
		}
		if err := r.reconcileMemberPVC(ctx, instance, member, memberDataPVCName(instance, member), replicaStorage(instance)); err != nil {
			return nil, fmt.Errorf("failed to reconcile the data PVC of replica member %s: %w", member, err)
		}
		if shadow := instance.Spec.Storage.Shadow; shadow != nil {
			if err := r.reconcileMemberPVC(ctx, instance, member, memberShadowPVCName(instance, member), *shadow); err != nil {
				return nil, fmt.Errorf("failed to reconcile the shadow PVC of replica member %s: %w", member, err)
			}
		}
		sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: instance.Namespace}}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
			return r.mutateReplicaStatefulSet(sts, instance, primary)
		}); err != nil {
			return nil, fmt.Errorf("failed to reconcile the StatefulSet of replica member %s: %w", member, err)
		}
		replicas = append(replicas, sts)
	}
	return replicas, nil
}

// rollOutdatedReplicas restarts, one at a time, the replica pods not
// running their StatefulSet's update revision, since a replica member's
// StatefulSet only replaces its pod once it's deleted (OnDelete; see
// mutateReplicaStatefulSet): a change to the replicas' pod template (e.g.
// spec.affinity, an operator upgrade's scripts) reaches every member at
// once. Not while a seed runs, which restarts its targets itself, nor a
// rollout with sync replicas, which restarts them in its own stage (see
// restartOutdatedReplicas). As with a single StatefulSet's rolling
// update, a sync replica restarted this way misses the primary's changes
// meanwhile and is seeded again. It never waits: a replica that stays down
// mustn't hold up the steps after it (a seed of the others).
func (r *InstanceReconciler) rollOutdatedReplicas(ctx context.Context, instance *kubebirdv1.Instance,
	replicas []*appsv1.StatefulSet) error {
	if replicaSeedInProgress(instance) || replicaRollout(instance) != nil {
		return nil
	}
	_, err := r.restartOutdatedReplicas(ctx, instance, replicas, "")
	return err
}

// restartOutdatedReplicas restarts the replica pods not yet on their
// StatefulSet's update revision (replicas, one per member), one at a time,
// the last member first, each once every streaming replica is ready
// again, returning what it waits for ("" once every pod runs its update
// revision and every streaming replica is ready). Only streaming replicas
// are waited for: a Failed one, fenced out of "<name>-ro", may never be
// ready. A deleted pod comes back on the update revision. version, when
// set, is the Firebird version every StatefulSet must have taken first.
func (r *InstanceReconciler) restartOutdatedReplicas(ctx context.Context, instance *kubebirdv1.Instance,
	replicas []*appsv1.StatefulSet, version string) (string, error) {
	onVersion := ""
	if version != "" {
		onVersion = " on Firebird " + version
	}
	streaming := map[string]bool{}
	if instance.Status.Replication != nil {
		for _, status := range instance.Status.Replication.Replicas {
			streaming[status.Name] = status.State == kubebirdv1.ReplicaStateStreaming
		}
	}
	var outdated *corev1.Pod
	for _, sts := range replicas {
		if (version != "" && statefulSetFirebirdVersion(sts) != version) ||
			sts.Status.ObservedGeneration != sts.Generation || sts.Status.UpdateRevision == "" {
			return fmt.Sprintf("Waiting for the StatefulSet of replica member %s to take its pod template%s", sts.Name, onVersion), nil
		}
		name := memberPodName(sts.Name)
		pod, err := r.getPod(ctx, instance, name)
		if err != nil {
			return "", err
		}
		switch {
		case pod == nil || pod.DeletionTimestamp != nil:
			if version == "" && !streaming[name] {
				// Recreated by its StatefulSet: nothing to wait for.
				continue
			}
			return fmt.Sprintf("Waiting for replica %s to restart%s", name, onVersion), nil
		case pod.Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision:
			outdated = pod // the last member wins
		case streaming[name] && !podReady(pod):
			return fmt.Sprintf("Waiting for replica %s to serve%s", name, onVersion), nil
		}
	}
	if outdated == nil {
		return "", nil
	}
	if err := r.Delete(ctx, outdated, client.Preconditions{UID: &outdated.UID}); client.IgnoreNotFound(err) != nil {
		return "", fmt.Errorf("failed to restart replica %s%s: %w", outdated.Name, onVersion, err)
	}
	logf.FromContext(ctx).Info("Restarted replica pod on its StatefulSet's update revision", "pod", outdated.Name,
		"version", version)
	return fmt.Sprintf("Restarting replica %s%s", outdated.Name, onVersion), nil
}

// fenceBeforeMajorChange fences each Failed replica before its member's
// StatefulSet moves to another major version than the one it runs, i.e. in
// a major upgrade's Restoring stage, where every replica is Failed
// (failReplicasForUpgrade). Fenced after the move instead, a pod the
// StatefulSet controller restarts in between keeps its seeded marker, and
// comes back on the new version serving its old copies through "<name>-ro"
// until the next reconcile fences it: a Firebird 5.0.4 server serves a
// 4.0.3 read-only replica copy as it is (confirmed on 2026-12-19).
//
// A ready replica is fenced (fenceReplica). One whose pod isn't ready, or
// is missing, can't be (there's nothing to exec into), so its data is
// discarded instead (discardReplicaData): its copy is of the old major,
// and it's seeded again in full like the others anyway.
func (r *InstanceReconciler) fenceBeforeMajorChange(ctx context.Context, instance *kubebirdv1.Instance) error {
	if instance.Status.Replication == nil {
		return nil
	}
	to, okTo := firebirdMajorVersion(instance.Spec.Version)
	for _, replica := range instance.Status.Replication.Replicas {
		member := podMember(instance, replica.Name)
		if replica.State != kubebirdv1.ReplicaStateFailed || member == "" {
			continue
		}
		sts := &appsv1.StatefulSet{}
		err := r.Get(ctx, client.ObjectKey{Name: member, Namespace: instance.Namespace}, sts)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("failed to get the StatefulSet of replica member %s: %w", member, err)
		}
		from, okFrom := firebirdMajorVersion(statefulSetFirebirdVersion(sts))
		if !okFrom || !okTo || from == to {
			continue
		}
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		if podReady(pod) {
			err = r.fenceReplica(ctx, pod)
		} else {
			err = r.discardReplicaData(ctx, instance, replica.Name, pod)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// discardReplicaData deletes the data PVC of the replica pod podName, then
// the pod itself (pod, nil when missing), so the replica comes back with
// an empty volume: no seeded marker, so not ready, until it's seeded. The
// PVC goes first: once it's being deleted, no new pod can be scheduled
// with it, so the pod the StatefulSet controller recreates never starts on
// the old copy; reconcileReplicaMembers creates a new, empty PVC once the
// old one is gone.
func (r *InstanceReconciler) discardReplicaData(ctx context.Context, instance *kubebirdv1.Instance, podName string,
	pod *corev1.Pod) error {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: memberDataPVCName(instance, podMember(instance, podName)), Namespace: instance.Namespace}}
	if err := r.Delete(ctx, pvc); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to delete the data PVC of replica %s: %w", podName, err)
	}
	if pod != nil {
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete replica pod %s: %w", podName, err)
		}
	}
	logf.FromContext(ctx).Info("Discarded the data of a replica that couldn't be fenced", "pod", podName)
	return nil
}

// syncReplicaStatuses keeps one status.replication.replicas entry per
// replica member's pod (replicaMembers), keeping the state of existing ones
// and adding new ones as Pending, and status.replicas at the number of
// streaming replicas.
func (r *InstanceReconciler) syncReplicaStatuses(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	if status == nil {
		status = &kubebirdv1.ReplicationStatus{}
	}
	existing := make(map[string]kubebirdv1.ReplicaStatus, len(status.Replicas))
	for _, replica := range status.Replicas {
		existing[replica.Name] = replica
	}
	replicas := make([]kubebirdv1.ReplicaStatus, 0, instance.Spec.Replicas)
	for _, name := range replicaMemberPods(instance) {
		replica, ok := existing[name]
		if !ok {
			replica = kubebirdv1.ReplicaStatus{Name: name, State: kubebirdv1.ReplicaStatePending,
				Message: "Waiting to be seeded from the primary"}
		}
		replicas = append(replicas, replica)
	}
	streaming := streamingReplicas(replicas)

	if instance.Status.Replication != nil && equality.Semantic.DeepEqual(instance.Status.Replication.Replicas, replicas) &&
		instance.Status.Replicas == streaming {
		return nil
	}
	status.Replicas = replicas
	instance.Status.Replication = status
	instance.Status.Replicas = streaming
	return r.Status().Update(ctx, instance)
}

// deleteReplicaResources deletes the replica side once spec.replicas is
// 0: every replica member's StatefulSet and PVCs (removeStaleMembers), the
// Services and the aliases ConfigMap, looking each up in the cache first,
// so an Instance that never had replicas costs no API call per reconcile.
// status.replicas goes back to 0; status.replication is cleared by
// reconcilePublications.
func (r *InstanceReconciler) deleteReplicaResources(ctx context.Context, instance *kubebirdv1.Instance) error {
	if err := r.removeStaleMembers(ctx, instance, nil); err != nil {
		return err
	}
	objects := []client.Object{
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaReadOnlyServiceName(instance), Namespace: instance.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: membersServiceName(instance), Namespace: instance.Namespace}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: replicaAliasesConfigMapName(instance), Namespace: instance.Namespace}},
	}
	for _, obj := range objects {
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("failed to get %T %s: %w", obj, obj.GetName(), err)
		}
		if err := r.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete %T %s: %w", obj, obj.GetName(), err)
		}
		logf.FromContext(ctx).Info("Deleted replica resource, since the Instance has no replicas",
			"kind", fmt.Sprintf("%T", obj), "name", obj.GetName())
	}
	if instance.Status.Replicas != 0 {
		instance.Status.Replicas = 0
		return r.Status().Update(ctx, instance)
	}
	return nil
}

// replicaDropScript drops the database $1 from a replica, through its
// server, as SYSDBA (password $2): gfix -shut single -force 0 first
// disconnects whatever is attached (clients of "<name>-ro", the primary's
// replication), since DROP DATABASE fails with "object ... is in use"
// otherwise. A read-only replica needs no gfix -replica none to be dropped.
// Confirmed against 4.0.3 and 5.0.4. A missing file is already dropped;
// gfix's failure is ignored, since it also fails ("Target shutdown mode is
// invalid") on a database a failed earlier attempt left shut down, and
// DROP DATABASE tells anyway. In async mode, $3 is the database's source
// directory: its receive marker and segments go, so the primary's
// archive command stops delivering there, but the directory stays, since
// the running replica's replication.conf still lists it until it restarts
// (a missing one logs an error every ~30s).
const replicaDropScript = `set -e
if [ -f "$1" ]; then
	` + binGfix + ` -shut single -force 0 ` + flagUser + ` ` + sysdbaUsername + ` ` + flagPassword + ` "$2" "localhost:$1" || true
	echo 'DROP DATABASE;' | ` + binIsql + ` -q ` + flagUser + ` ` + sysdbaUsername + ` ` + flagPassword + ` "$2" "localhost:$1"
fi
if [ -n "$3" ] && [ -d "$3" ]; then
	rm -f "$3/` + replicaReceiveMarkerName + `"
	find "$3" -mindepth 1 -delete
fi
`

// droppedReplicaDatabases returns the databases replica holds that the
// primary no longer replicates, i.e. dropped from spec.databases.
func droppedReplicaDatabases(instance *kubebirdv1.Instance, databases []string) []string {
	replicated := replicatedDatabases(instance)
	return slices.DeleteFunc(slices.Clone(databases), func(name string) bool { return slices.Contains(replicated, name) })
}

// dropReplicaDatabases drops, from every replica whose pod is ready, the
// databases dropped on the primary (still in its
// status.replication.replicas[].databases), and then forgets them. A
// replica whose pod isn't ready keeps them listed until it is: the primary
// no longer replicates them, since replication.conf only has blocks for
// status.databases.
func (r *InstanceReconciler) dropReplicaDatabases(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	if status == nil {
		return nil
	}
	changed := false
	var password string
	for i := range status.Replicas {
		replica := &status.Replicas[i]
		dropped := droppedReplicaDatabases(instance, replica.Databases)
		if len(dropped) == 0 {
			continue
		}
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		if seedPodStateOf(pod) != seedPodServing || !podReady(pod) {
			logf.FromContext(ctx).Info("Waiting for the replica pod to be ready to drop databases",
				"pod", replica.Name, "databases", dropped)
			continue
		}
		if password == "" {
			if password, err = r.sysdbaPassword(ctx, instance); err != nil {
				return err
			}
		}
		for _, name := range dropped {
			sourceDir := ""
			if asyncReplication(instance) {
				sourceDir = path.Join(replicationDataMountPath, name)
			}
			if _, err := r.execInPodWithSecrets(ctx, instance.Namespace, pod.Name, "",
				"sh", "-c", replicaDropScript, "sh", path.Join(primaryDataMountPath, name), secret(password), sourceDir); err != nil {
				return fmt.Errorf("failed to drop database %q from replica %s: %w", name, pod.Name, err)
			}
			logf.FromContext(ctx).Info("Dropped database from replica", "pod", pod.Name, "database", name)
			replica.Databases = slices.DeleteFunc(replica.Databases, func(db string) bool { return db == name })
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return r.Status().Update(ctx, instance)
}

// forgetReplicaCopies drops names from every replica's databases, for
// databases created or restored on the primary: a copy a replica holds
// under that name is of an older file, replaced when the replica is seeded
// with the new one.
func forgetReplicaCopies(instance *kubebirdv1.Instance, names ...string) {
	if instance.Status.Replication == nil || len(names) == 0 {
		return
	}
	for i := range instance.Status.Replication.Replicas {
		replica := &instance.Status.Replication.Replicas[i]
		replica.Databases = slices.DeleteFunc(replica.Databases, func(db string) bool { return slices.Contains(names, db) })
	}
}
