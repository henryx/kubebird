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

// Replica side of sync replication (spec.replicas): a "<name>-replica"
// StatefulSet of read-only Firebird servers, each with its own data PVC,
// reached by the primary through the headless "<name>-replica" Service
// (see replicaHost) and by clients through "<name>-ro". A replica pod
// starts with the image's default security database and no database: it
// only serves once seeded from the primary (TODO.md, section 4), which
// replaces its security database with a replica of the primary's and
// writes replicaSeededMarker, the readiness probe's condition.
const (
	// replicaComponentValue is the replica pods' app.kubernetes.io/component
	// label, so neither the primary's Service nor firebirdPodSelector (the
	// scheduled backups' pod affinity) ever matches them.
	replicaComponentValue = "firebird-replica"

	// replicaDataVolumeName is the volumeClaimTemplate each replica's data
	// PVC ("data-<name>-replica-<n>") comes from, mounted where the primary
	// mounts its own, so every database keeps its path.
	replicaDataVolumeName = "data"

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

// replicaPodSelector returns the labels selecting an Instance's replica pods.
func replicaPodSelector(name string) map[string]string {
	labels := labelsForInstance(name)
	labels[firebirdComponentLabelKey] = replicaComponentValue
	return labels
}

// replicaPodName returns the name of the Instance's n-th replica pod.
func replicaPodName(instance *kubebirdv1.Instance, n int32) string {
	return fmt.Sprintf("%s-%d", replicaServiceName(instance), n)
}

// replicaReadOnlyServiceName returns the name of the replicas' client
// Service.
func replicaReadOnlyServiceName(instance *kubebirdv1.Instance) string {
	return instance.Name + replicaReadOnlyServiceSuffix
}

// replicaAliasesConfigMapName returns the name of the replicas'
// databases.conf ConfigMap.
func replicaAliasesConfigMapName(instance *kubebirdv1.Instance) string {
	return replicaServiceName(instance) + "-aliases"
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

// mutateReplicaHeadlessService populates the headless Service giving every
// replica pod the DNS name the primary's replication.conf uses. Not-ready
// pods are published too: a replica is reached while it's being seeded,
// before its readiness probe passes.
func (r *InstanceReconciler) mutateReplicaHeadlessService(svc *corev1.Service, instance *kubebirdv1.Instance) error {
	svc.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	svc.Spec.ClusterIP = corev1.ClusterIPNone
	svc.Spec.PublishNotReadyAddresses = true
	svc.Spec.Selector = replicaPodSelector(instance.Name)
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
	svc.Spec.Selector = replicaPodSelector(instance.Name)
	svc.Spec.Ports = []corev1.ServicePort{{
		Name:       containerName,
		Protocol:   corev1.ProtocolTCP,
		Port:       port,
		TargetPort: intstr.FromInt32(firebirdPort),
	}}
	return controllerutil.SetControllerReference(instance, svc, r.Scheme)
}

// mutateReplicaStatefulSet populates the replicas' StatefulSet. Unlike the
// primary's, its pods don't set FIREBIRD_ROOT_PASSWORD: the image's
// entrypoint exits 1 changing SYSDBA's password in a read-only replica
// security database (confirmed against 4.0.3 and 5.0.4), and SYSDBA's
// password reaches the replicas through the replicated security database
// instead. The selector, pod management policy and volumeClaimTemplates
// are immutable, so they're only set on creation: a later change to
// replication.storage, like storage.primary's, doesn't resize anything.
func (r *InstanceReconciler) mutateReplicaStatefulSet(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) error {
	labels := replicaPodSelector(instance.Name)
	image := fmt.Sprintf("%s:%s", instance.Spec.Image, instance.Spec.Version)
	securityContext := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	dataMount := corev1.VolumeMount{Name: replicaDataVolumeName, MountPath: primaryDataMountPath}

	if sts.CreationTimestamp.IsZero() {
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		// A replica waits for its seed, not for the replicas before it.
		sts.Spec.PodManagementPolicy = appsv1.ParallelPodManagement
		storage := replicaStorage(instance)
		claim := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: replicaDataVolumeName, Labels: labelsForInstance(instance.Name)},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: storage.Size.DeepCopy()},
				},
			},
		}
		if storage.Class != "" {
			claim.Spec.StorageClassName = ptr.To(storage.Class)
		}
		sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{claim}
	}

	sts.Labels = withFirebirdVersionLabel(instance, labels)
	sts.Spec.Replicas = ptr.To(instance.Spec.Replicas)
	sts.Spec.ServiceName = replicaServiceName(instance)
	// A replica's data is a copy of the primary's: dropped with the replica.
	sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
		WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
		WhenScaled:  appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
	}
	sts.Spec.Template.Labels = labels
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
		Command:         []string{"sh", "-c", replicaSeedScript()},
		Env:             []corev1.EnvVar{{Name: securityDatabaseEnvName, Value: securityDatabasePath(instance)}},
		VolumeMounts:    []corev1.VolumeMount{dataMount},
	}}
	sts.Spec.Template.Spec.Containers = []corev1.Container{{
		Name:            containerName,
		Image:           image,
		SecurityContext: securityContext,
		Ports:           []corev1.ContainerPort{{Name: containerName, ContainerPort: firebirdPort}},
		Env: []corev1.EnvVar{
			{Name: securityDatabaseEnvName, Value: securityDatabasePath(instance)},
		},
		VolumeMounts: []corev1.VolumeMount{
			dataMount,
			{Name: aliasesVolumeName, MountPath: aliasesMountPath, SubPath: aliasesMountFileName, ReadOnly: true},
		},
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
		Name: aliasesVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: replicaAliasesConfigMapName(instance)},
			},
		},
	}}
	sts.Spec.Template.Spec.Affinity = instance.Spec.Affinity.DeepCopy()
	return controllerutil.SetControllerReference(instance, sts, r.Scheme)
}

// reconcileReplicas keeps the replica side in step with spec.replicas: the
// replicas' StatefulSet, Services and aliases ConfigMap while it's greater
// than 0 (deleted once it's not, the StatefulSet taking its PVCs along),
// and one status.replication.replicas entry per replica pod, Pending until
// seeded, then seeds them (reconcileReplicaSeed). primary is the primary's
// StatefulSet.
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
	headless := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaServiceName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, headless, func() error {
		return r.mutateReplicaHeadlessService(headless, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile replica headless Service: %w", err)
	}
	readOnly := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaReadOnlyServiceName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, readOnly, func() error {
		return r.mutateReplicaReadOnlyService(readOnly, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile read-only Service: %w", err)
	}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: replicaServiceName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		return r.mutateReplicaStatefulSet(sts, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile replica StatefulSet: %w", err)
	}

	if err := r.syncReplicaStatuses(ctx, instance); err != nil {
		return err
	}
	return r.reconcileReplicaSeed(ctx, instance, primary)
}

// syncReplicaStatuses keeps one status.replication.replicas entry per
// replica pod, keeping the state of existing ones and adding new ones as
// Pending, and status.replicas at the number of streaming replicas.
func (r *InstanceReconciler) syncReplicaStatuses(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	if status == nil {
		status = &kubebirdv1.ReplicationStatus{}
	}
	existing := make(map[string]kubebirdv1.ReplicaStatus, len(status.Replicas))
	for _, replica := range status.Replicas {
		existing[replica.Name] = replica
	}
	replicated := replicatedDatabases(instance)
	replicas := make([]kubebirdv1.ReplicaStatus, 0, instance.Spec.Replicas)
	for n := range instance.Spec.Replicas {
		name := replicaPodName(instance, n)
		replica, ok := existing[name]
		if !ok {
			replica = kubebirdv1.ReplicaStatus{Name: name, State: kubebirdv1.ReplicaStatePending,
				Message: "Waiting to be seeded from the primary"}
		}
		// A dropped database leaves the replicas' too (and with it
		// replication.conf), so one created again under the same name is
		// seeded again. Its copy stays on the replica's volume.
		if slices.ContainsFunc(replica.Databases, func(db string) bool { return !slices.Contains(replicated, db) }) {
			replica.Databases = slices.DeleteFunc(slices.Clone(replica.Databases),
				func(db string) bool { return !slices.Contains(replicated, db) })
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
// 0, looking each object up in the cache first, so an Instance that never
// had replicas costs no API call per reconcile. Deleting the StatefulSet
// deletes its PVCs too (its retention policy). status.replicas goes back
// to 0; status.replication is cleared by reconcilePublications.
func (r *InstanceReconciler) deleteReplicaResources(ctx context.Context, instance *kubebirdv1.Instance) error {
	objects := []client.Object{
		&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: replicaServiceName(instance), Namespace: instance.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaReadOnlyServiceName(instance), Namespace: instance.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: replicaServiceName(instance), Namespace: instance.Namespace}},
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
