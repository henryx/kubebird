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
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
	"github.com/henryx/kubebird/internal/fence"
)

// Primary side of Firebird's own replication (spec.replicas,
// spec.replication), Firebird 4.0 and later. Confirmed against the 4.0.3
// and 5.0.4 images (see docs/design/replication-research.md):
//   - replication.conf has one "database = <path> { ... }" block per
//     replicated database, read when the database is attached, so a
//     change is applied by restarting the pod (replicationConfigAnnotationKey);
//   - a database is published with ALTER DATABASE ENABLE PUBLICATION and
//     INCLUDE ALL TO PUBLICATION over the server, both idempotent, and a
//     published database with no (or an empty) block in replication.conf
//     replicates nothing and logs no error;
//   - the security database can only be published embedded with no server
//     running, so security-database-init does it (replicationPublishScript);
//   - with Firebird's defaults (disable_on_error = true, report_errors =
//     false), a sync replica that can't be reached doesn't fail the
//     primary's commits, but disables replication of that database until
//     it's next attached afresh, and the replica silently misses whatever
//     changed in between: such a replica has to be reseeded (user
//     decision), with the primary's writes paused while seeding (user
//     decision, see docs/design/replication-research.md).
const (
	replicationSecretKey           = "replication.conf"
	replicationMountPath           = "/opt/firebird/replication.conf"
	replicationVolumeName          = "replication"
	replicationConfigAnnotationKey = "kubebird.github.io/replication-config-hash"

	// replicationMinMajorVersion is the first Firebird major version with
	// replication.
	replicationMinMajorVersion = 4
)

// replicationPublishScript publishes the database isql is connected to,
// with every table. Both statements are idempotent (confirmed against
// 4.0.3 and 5.0.4), so it's safe to run again.
const replicationPublishScript = "ALTER DATABASE ENABLE PUBLICATION;\nALTER DATABASE INCLUDE ALL TO PUBLICATION;\nCOMMIT;\nQUIT;\n"

// replicationPasswordUnsupportedChars are the characters a password in a
// sync_replica "user:password@host:db" entry can't hold, confirmed against
// 4.0.3 and 5.0.4: "#" starts a comment, '"', "{" and "}" make the line
// illegal, and Firebird 4.0 splits the entry at the first "@". Generated
// passwords (base64url) never contain them.
const replicationPasswordUnsupportedChars = `@#"{}`

// replicationEnabled reports whether the Instance declares replicas.
func replicationEnabled(instance *kubebirdv1.Instance) bool {
	return instance.Spec.Replicas > 0
}

// replicationMode returns spec.replication.mode, sync when unset.
func replicationMode(instance *kubebirdv1.Instance) kubebirdv1.ReplicationMode {
	if instance.Spec.Replication.Mode == "" {
		return kubebirdv1.ReplicationModeSync
	}
	return instance.Spec.Replication.Mode
}

// replicationSecretName returns the name of the Secret holding the
// primary's replication.conf. A Secret rather than a ConfigMap, since sync
// replication puts SYSDBA's password in it.
func replicationSecretName(instance *kubebirdv1.Instance) string {
	return instance.Name + "-replication"
}

// replicaHost returns the host/port the primary reaches a replica pod on,
// through the members' headless Service.
func replicaHost(instance *kubebirdv1.Instance, podName string) string {
	return fmt.Sprintf("%s.%s.%s.svc/%d", podName, membersServiceName(instance), instance.Namespace, firebirdPort)
}

// replicaProxyHost returns the host/port the primary's replication.conf
// names a replica by: its address on the sidecar's proxy (fence.Proxy),
// which fails the connection within seconds when the replica doesn't
// answer, or replicaHost for a pod that isn't a member's.
func replicaProxyHost(instance *kubebirdv1.Instance, podName string) string {
	n, ok := memberOrdinal(instance, podMember(instance, podName))
	if !ok {
		return replicaHost(instance, podName)
	}
	return fmt.Sprintf("%s/%d", fence.ProxyAddress(n), fence.ProxyPort)
}

// replicatedDatabases returns the file names of the databases the primary
// replicates: the security database, then every created database, all in
// primaryDataMountPath. The replicas keep them at the same paths.
func replicatedDatabases(instance *kubebirdv1.Instance) []string {
	return append([]string{securityDatabaseFileName(instance)}, instance.Status.Databases...)
}

// replicaTargets returns, per database file name, the sorted names of the
// replicas the primary sends that database's changes to: a Streaming
// replica for the databases it holds
// (status.replication.replicas[].databases), a Seeding one for those plus
// the ones the seed in progress copies to it, and a Failed one that missed
// changes (failedAt set) for the databases it held, so that seeding it
// again lists the same replicas and only changes the primary's hold. A
// seeding replica is listed before its copy is done because the primary's
// server only starts once it is (docs/design/replication-research.md,
// section 4): it then streams right away, and finishing the seed leaves
// replication.conf, and so the primary's pod, alone. A database no replica
// holds yet has none, so creating one doesn't change replication.conf
// either.
func replicaTargets(instance *kubebirdv1.Instance) map[string][]string {
	status := instance.Status.Replication
	if status == nil {
		return nil
	}
	seeding := map[string][]string{}
	if status.Seed != nil {
		for _, target := range status.Seed.Replicas {
			seeding[target.Name] = target.Databases
		}
	}
	targets := map[string][]string{}
	for _, replica := range status.Replicas {
		var databases []string
		switch replica.State {
		case kubebirdv1.ReplicaStateStreaming:
			databases = replica.Databases
		case kubebirdv1.ReplicaStateSeeding:
			databases = append(slices.Clone(replica.Databases), seeding[replica.Name]...)
		case kubebirdv1.ReplicaStateFailed:
			// Missed changes, and kept listed until its seed (see
			// detachUnreachableReplicas): its copies are diverged, but it's
			// out of "<name>-ro", and the seed replaces them.
			if replica.FailedAt == nil {
				continue
			}
			databases = replica.Databases
		default:
			continue
		}
		for _, name := range databases {
			if !slices.Contains(targets[name], replica.Name) {
				targets[name] = append(targets[name], replica.Name)
			}
		}
	}
	for _, names := range targets {
		slices.Sort(names)
	}
	return targets
}

// replicationConfig renders the primary's replication.conf: with sync
// replication, one block per replicated database some replica holds or is
// being seeded with (see replicaTargets), listing each such replica as a
// sync_replica. With no such replica it holds no block at all. Async mode
// has its own (asyncReplicationConfig).
func replicationConfig(instance *kubebirdv1.Instance, password string) string {
	if asyncReplication(instance) {
		return asyncReplicationConfig(instance)
	}
	var b strings.Builder
	b.WriteString("# Generated by Kubebird: changes are overwritten.\n")
	targets := replicaTargets(instance)
	for _, name := range replicatedDatabases(instance) {
		replicas := targets[name]
		if len(replicas) == 0 {
			continue
		}
		dbPath := path.Join(primaryDataMountPath, name)
		fmt.Fprintf(&b, "\ndatabase = %s\n{\n", dbPath)
		for _, replica := range replicas {
			fmt.Fprintf(&b, "\tsync_replica = %s:%s@%s:%s\n", sysdbaUsername, password, replicaProxyHost(instance, replica), dbPath)
		}
		b.WriteString("}\n")
	}
	return b.String()
}

// checkReplicationSupported refuses replication the primary can't run: a
// server older than Firebird 4.0 (once its version is known: CEL already
// refuses a spec.version starting with "3.", but not a tag like "latest"),
// and, in sync mode, a SYSDBA password replication.conf can't hold (async
// mode's holds none). A detected version of another major than
// spec.version's (e.g. a 3.0 server being upgraded to 4.0, with replicas
// added at the same time) is stale: refusing on it would keep the
// StatefulSet from ever running the new version to detect.
func checkReplicationSupported(instance *kubebirdv1.Instance, password string) error {
	if !replicationEnabled(instance) {
		return nil
	}
	if major, ok := firebirdMajorVersion(instance.Status.FirebirdVersion); ok && major < replicationMinMajorVersion &&
		!detectedVersionStale(instance) {
		return fmt.Errorf("replicas needs Firebird %d.0 or later, but the server runs %s",
			replicationMinMajorVersion, instance.Status.FirebirdVersion)
	}
	if replicationMode(instance) == kubebirdv1.ReplicationModeSync &&
		(strings.ContainsAny(password, replicationPasswordUnsupportedChars) || strings.TrimSpace(password) != password) {
		return fmt.Errorf("replicas needs a SYSDBA password without any of %s and without leading or trailing spaces: "+
			"replication.conf can't hold it", replicationPasswordUnsupportedChars)
	}
	return nil
}

// detectedVersionStale reports whether status.firebirdVersion is of another
// major version than spec.version, i.e. from before a version change the
// server hasn't been detected on yet. A spec.version with no major version
// to tell (e.g. "latest") never makes it stale.
func detectedVersionStale(instance *kubebirdv1.Instance) bool {
	detected, okDetected := firebirdMajorVersion(instance.Status.FirebirdVersion)
	wanted, okWanted := firebirdMajorVersion(instance.Spec.Version)
	return okDetected && okWanted && detected != wanted
}

// reconcileReplicationSecret keeps the Secret holding the primary's
// replication.conf in step with spec.replicas: created or updated while
// replication is enabled, deleted once it's not.
func (r *InstanceReconciler) reconcileReplicationSecret(ctx context.Context, instance *kubebirdv1.Instance, password string) error {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: replicationSecretName(instance), Namespace: instance.Namespace}}
	if !replicationEnabled(instance) {
		// Checked in the cache first, so an Instance that never had
		// replicas costs no API call per reconcile.
		if err := r.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("failed to get replication Secret: %w", err)
		}
		if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete replication Secret: %w", err)
		}
		logf.FromContext(ctx).Info("Deleted replication Secret, since the Instance has no replicas")
		return nil
	}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		secret.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
		secret.Data = replicationSecretData(instance, password)
		return controllerutil.SetControllerReference(instance, secret, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile replication Secret: %w", err)
	}
	return nil
}

// replicationSecretData returns the replication Secret's content: the
// primary's replication.conf, plus the archive command in async mode.
func replicationSecretData(instance *kubebirdv1.Instance, password string) map[string][]byte {
	data := map[string][]byte{replicationSecretKey: []byte(replicationConfig(instance, password))}
	if asyncReplication(instance) {
		data[replicationArchiveScriptKey] = []byte(asyncArchiveScript)
		// Not hashed (see replicationConfigHash): read live by the
		// archive command.
		data[replicationReplicasKey] = []byte(replicaPodNames(instance))
	}
	return data
}

// replicationConfigHash hashes what the primary reads from the replication
// Secret, so a change restarts it.
func replicationConfigHash(instance *kubebirdv1.Instance, password string) string {
	config := replicationConfig(instance, password)
	if asyncReplication(instance) {
		config += asyncArchiveScript
	}
	return sha256Hex(config)
}

// addReplicationToPodTemplate mounts the primary's replication.conf into
// the firebird container and hashes it into the pod template, so a changed
// configuration restarts the pod: Firebird only reads it when a database
// is attached, which a running server may never do again. It also mounts
// replication.log from the primary's PVC (replicationLogFileName).
func addReplicationToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance, password string) {
	if !replicationEnabled(instance) {
		return
	}
	template := &sts.Spec.Template
	template.Annotations[replicationConfigAnnotationKey] = replicationConfigHash(instance, password)
	template.Spec.Volumes = append(template.Spec.Volumes, corev1.Volume{
		Name: replicationVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: replicationSecretName(instance)},
		},
	})
	for i := range template.Spec.Containers {
		if template.Spec.Containers[i].Name == containerName {
			template.Spec.Containers[i].VolumeMounts = append(template.Spec.Containers[i].VolumeMounts, corev1.VolumeMount{
				Name:      replicationVolumeName,
				MountPath: replicationMountPath,
				SubPath:   replicationSecretKey,
				ReadOnly:  true,
			}, corev1.VolumeMount{
				// Kept on the PVC (see reconcileReplicationLog).
				Name:      primaryVolumeName,
				MountPath: replicationLogMountPath,
				SubPath:   replicationLogFileName,
			})
		}
	}
}

// securityDatabasePublishScript publishes the security database from
// security-database-init: the server refuses remote access to it ("no
// permission for remote access to database security.db"), and only an
// embedded connection with no server running can alter it. Runs on every
// pod start, since publishing is idempotent.
func securityDatabasePublishScript(instance *kubebirdv1.Instance) string {
	return fmt.Sprintf("%s -q -b %s %s %s <<'SQLEOF'\n%sSQLEOF\n",
		binIsql, flagUser, sysdbaUsername, shellQuote(securityDatabasePath(instance)), replicationPublishScript)
}

// reconcilePublications publishes every created database not published
// yet, once the pod is ready, and records them (with the security database,
// published by security-database-init once the running pod has it in its
// template) in status.replication.publishedDatabases. A database dropped
// from status.databases, or created or restored again, is forgotten first
// (see reconcileDatabases), so it's published again.
func (r *InstanceReconciler) reconcilePublications(ctx context.Context, instance *kubebirdv1.Instance, sts *appsv1.StatefulSet) error {
	if !replicationEnabled(instance) {
		if instance.Status.Replication == nil {
			return nil
		}
		instance.Status.Replication = nil
		return r.Status().Update(ctx, instance)
	}
	if sts.Status.ReadyReplicas == 0 {
		return nil
	}

	status := instance.Status.Replication
	if status == nil {
		status = &kubebirdv1.ReplicationStatus{}
	}
	published := make(map[string]bool, len(status.PublishedDatabases))
	for _, name := range status.PublishedDatabases {
		published[name] = true
	}

	var toPublish []string
	for _, name := range instance.Status.Databases {
		if !published[name] {
			toPublish = append(toPublish, name)
		}
	}
	securityDatabase := securityDatabaseFileName(instance)
	securityPublished := published[securityDatabase] || !podTemplateRolledOut(sts)
	if len(toPublish) == 0 && securityPublished && instance.Status.Replication != nil {
		return nil
	}

	if len(toPublish) > 0 {
		password, err := r.sysdbaPassword(ctx, instance)
		if err != nil {
			return err
		}
		podName := firebirdPodName(instance)
		for _, name := range toPublish {
			// Over the server (localhost:), as confirmed against the
			// images: the database is attached by the server already.
			if _, err := r.execInPodWithSecrets(ctx, instance.Namespace, podName, replicationPublishScript,
				binIsql, "-q", "-b", flagUser, sysdbaUsername, flagPassword, secret(password),
				"localhost:"+path.Join(primaryDataMountPath, name)); err != nil {
				return fmt.Errorf("failed to publish database %q for replication: %w", name, err)
			}
			logf.FromContext(ctx).Info("Published database for replication", "database", name)
			published[name] = true
		}
	}
	if podTemplateRolledOut(sts) {
		published[securityDatabase] = true
	}

	names := make([]string, 0, len(published))
	for name := range published {
		names = append(names, name)
	}
	slices.Sort(names)
	status.PublishedDatabases = names
	instance.Status.Replication = status
	return r.Status().Update(ctx, instance)
}

// podTemplateRolledOut reports whether the StatefulSet's ready pod runs its
// current pod template, e.g. with security-database-init's publication.
func podTemplateRolledOut(sts *appsv1.StatefulSet) bool {
	return sts.Status.ReadyReplicas > 0 &&
		sts.Status.ObservedGeneration == sts.Generation &&
		sts.Status.UpdateRevision != "" &&
		sts.Status.CurrentRevision == sts.Status.UpdateRevision
}

// forgetPublications drops names from status.replication.publishedDatabases,
// for databases dropped, or created or restored again, so a database is
// published again whenever its file is new.
func forgetPublications(instance *kubebirdv1.Instance, names ...string) {
	if instance.Status.Replication == nil || len(names) == 0 {
		return
	}
	forget := make(map[string]bool, len(names))
	for _, name := range names {
		forget[name] = true
	}
	instance.Status.Replication.PublishedDatabases = slices.DeleteFunc(instance.Status.Replication.PublishedDatabases,
		func(name string) bool { return forget[name] })
}
