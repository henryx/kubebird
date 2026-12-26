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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const resourceNamespace = "default"

const testDatabaseName = "instance.fdb"

const (
	testImage   = "firebirdsql/firebird"
	testVersion = "3.0.14"
)

var _ = Describe("Instance Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		instance := &kubebirdv1.Instance{}
		secretName := types.NamespacedName{Name: resourceName + "-user-sysdba", Namespace: resourceNamespace}
		aliasesConfigMapNameNN := types.NamespacedName{Name: resourceName + "-aliases", Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			By("creating the custom resource for the Kind Instance")
			err := k8sClient.Get(ctx, typeNamespacedName, instance)
			if err != nil && errors.IsNotFound(err) {
				resource := &kubebirdv1.Instance{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: kubebirdv1.InstanceSpec{
						Image:   testImage,
						Version: testVersion,
						Databases: []kubebirdv1.DatabaseSpec{
							{Name: testDatabaseName},
						},
						Storage: kubebirdv1.StorageSpec{
							Primary: kubebirdv1.StorageVolumeSpec{
								Size: apiresource.MustParse("3Gi"),
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &kubebirdv1.Instance{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("Letting the controller process the deletion and remove its finalizer")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, typeNamespacedName, resource)).To(HaveOccurred())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, secretName, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
		It("should reconcile the Service, ConfigMap and StatefulSet for the instance", func() {
			By("Reconciling the created resource")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("auto-creating the SYSDBA Secret with a generated password")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, secretName, secret)).To(Succeed())
			Expect(secret.Data).To(HaveKeyWithValue("username", []byte("SYSDBA")))
			Expect(secret.Data).To(HaveKey("password"))
			Expect(secret.Data["password"]).NotTo(BeEmpty())
			Expect(secret.Labels).To(HaveKeyWithValue("kubebird.github.io/instance", resourceName))
			Expect(secret.OwnerReferences).To(BeEmpty(), "the SYSDBA Secret must not be owned by the Instance, so it survives deletion")

			By("registering a database alias in the aliases ConfigMap")
			cm := &corev1.ConfigMap{}
			Expect(k8sClient.Get(ctx, aliasesConfigMapNameNN, cm)).To(Succeed())
			Expect(cm.Data["databases.conf"]).To(ContainSubstring("instance.fdb = /var/lib/firebird/data/instance.fdb"))

			By("also registering the security database alias, since it mounts over the image's own databases.conf")
			Expect(cm.Data["databases.conf"]).To(ContainSubstring("security.db = /var/lib/firebird/data/security3.fdb"))
			Expect(cm.Data["databases.conf"]).To(ContainSubstring("RemoteAccess = false"))

			By("creating the Service exposing the instance")
			svc := &corev1.Service{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, svc)).To(Succeed())
			Expect(svc.Spec.Ports).To(HaveLen(1))
			Expect(svc.Spec.Ports[0].Port).To(Equal(int32(3050)))
			Expect(svc.Labels).To(HaveKeyWithValue("kubebird.github.io/instance", resourceName))

			By("creating a PVC named <instance>-primary for the primary data")
			pvc := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: resourceName + "-0-data", Namespace: resourceNamespace}, pvc)).To(Succeed())
			Expect(pvc.Spec.Resources.Requests[corev1.ResourceStorage]).To(Equal(apiresource.MustParse("3Gi")))
			Expect(pvc.Labels).To(HaveKeyWithValue("kubebird.github.io/instance", resourceName))
			Expect(pvc.OwnerReferences).To(BeEmpty(), "the PVC must not be owned by the Instance, so it isn't garbage-collected along with it")

			By("creating the StatefulSet running Firebird")
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(typeNamespacedName), sts)).To(Succeed())
			Expect(sts.Spec.Template.Spec.Containers).To(HaveLen(1))
			Expect(sts.Spec.Template.Spec.Containers[0].Image).To(Equal(testImage + ":" + testVersion))
			Expect(sts.Labels).To(HaveKeyWithValue("kubebird.github.io/instance", resourceName))
			Expect(sts.Labels).NotTo(HaveKey("kubebird.github.io/firebird-version"),
				"the version label is only added once the running server has reported its version")

			By("annotating the pod template with a hash of the SYSDBA Secret's current password")
			Expect(sts.Spec.Template.Annotations).To(HaveKeyWithValue(
				"kubebird.github.io/sysdba-password-hash", sha256Hex(string(secret.Data["password"]))))

			By("running the security-database-init initContainer before it, to seed the primary PVC's security database")
			Expect(sts.Spec.Template.Spec.InitContainers).To(HaveLen(1))
			Expect(sts.Spec.Template.Spec.InitContainers[0].Name).To(Equal("security-database-init"))
			Expect(sts.Spec.Template.Spec.InitContainers[0].Image).To(Equal(testImage + ":" + testVersion))

			By("mounting the primary PVC by name rather than via a volumeClaimTemplate")
			Expect(sts.Spec.VolumeClaimTemplates).To(BeEmpty())
			var primaryVolume *corev1.Volume
			for i := range sts.Spec.Template.Spec.Volumes {
				if sts.Spec.Template.Spec.Volumes[i].Name == "primary" {
					primaryVolume = &sts.Spec.Template.Spec.Volumes[i]
				}
			}
			Expect(primaryVolume).NotTo(BeNil())
			Expect(primaryVolume.PersistentVolumeClaim).NotTo(BeNil())
			Expect(primaryVolume.PersistentVolumeClaim.ClaimName).To(Equal(resourceName + "-0-data"))

			By("marking the instance as not yet Available")
			updated := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, updated)).To(Succeed())
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, conditionTypeAvailable)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))

			By("reporting the Provisioning phase, since the StatefulSet pod isn't ready")
			Expect(updated.Status.Phase).To(Equal("Provisioning"))

			By("not yet provisioning any database, since the StatefulSet pod isn't ready")
			Expect(updated.Status.Databases).To(BeEmpty())
			Expect(updated.Status.DatabaseCount).To(Equal(int32(0)))

			By("not reporting any reconcile error")
			Expect(updated.Status.Error).To(BeEmpty())

			By("mirroring the Available condition's message into status.message")
			Expect(updated.Status.Message).To(Equal("Waiting for the Firebird StatefulSet to become ready"))

			By("adding the finalizer so deletion can be observed")
			Expect(updated.Finalizers).To(ContainElement(finalizerName))
		})

		It("changes the StatefulSet's pod template when the SYSDBA Secret's password is rotated", func() {
			By("reconciling once to create the StatefulSet with the initial password's hash")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(typeNamespacedName), sts)).To(Succeed())
			hashBefore := sts.Spec.Template.Annotations["kubebird.github.io/sysdba-password-hash"]
			Expect(hashBefore).NotTo(BeEmpty())

			By("overwriting the Secret's password")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, secretName, secret)).To(Succeed())
			secret.Data["password"] = []byte("a-different-password")
			Expect(k8sClient.Update(ctx, secret)).To(Succeed())

			By("reconciling again")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, primaryMemberKey(typeNamespacedName), sts)).To(Succeed())

			By("changing the pod template's password-hash annotation, so the StatefulSet controller restarts the pod")
			Expect(sts.Spec.Template.Annotations["kubebird.github.io/sysdba-password-hash"]).
				NotTo(Equal(hashBefore))
		})

		It("fails to reconcile when spec.authentication.sysdba.secretRef names a Secret that doesn't exist", func() {
			By("reconciling the shared test-resource Instance created in BeforeEach, so the outer AfterEach cleanup finds its Secret")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("creating an Instance referencing a SYSDBA Secret that was never created")
			missingTypeNamespacedName := types.NamespacedName{Name: "test-missing-secretref", Namespace: resourceNamespace}
			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      missingTypeNamespacedName.Name,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Authentication: kubebirdv1.AuthenticationSpec{
						kubebirdv1.SysdbaUserName: {SecretRef: "does-not-exist-sysdba"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			By("reconciling and expecting an error, since the referenced Secret doesn't exist")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: missingTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does-not-exist-sysdba"))

			By("not auto-creating a Secret with that name")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "does-not-exist-sysdba", Namespace: resourceNamespace},
				&corev1.Secret{})).To(HaveOccurred())

			By("cleaning up the Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: missingTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
		})

		It("uses a pre-existing Secret unmodified when spec.authentication.sysdba.secretRef points to it, and doesn't delete it when the Instance is deleted", func() {
			By("reconciling the shared test-resource Instance created in BeforeEach, so the outer AfterEach cleanup finds its Secret")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("pre-creating a SYSDBA Secret with a fixed password before the Instance exists")
			presetSecretName := types.NamespacedName{Name: "test-preexisting-sysdba", Namespace: resourceNamespace}
			preset := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: presetSecretName.Name, Namespace: resourceNamespace},
				StringData: map[string]string{"username": "SYSDBA", "password": "a-preset-password"},
			}
			Expect(k8sClient.Create(ctx, preset)).To(Succeed())

			By("creating an Instance referencing that Secret")
			presetTypeNamespacedName := types.NamespacedName{Name: "test-preexisting-secretref", Namespace: resourceNamespace}
			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      presetTypeNamespacedName.Name,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Authentication: kubebirdv1.AuthenticationSpec{
						kubebirdv1.SysdbaUserName: {SecretRef: presetSecretName.Name},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			By("reconciling without error, using the pre-existing Secret as-is")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: presetTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("leaving the pre-existing Secret's password untouched")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, presetSecretName, secret)).To(Succeed())
			Expect(string(secret.Data["password"])).To(Equal("a-preset-password"))

			By("deleting the Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: presetTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, presetTypeNamespacedName, &kubebirdv1.Instance{})).To(HaveOccurred())

			By("not deleting the Secret, since it's never owned by the Instance")
			Expect(k8sClient.Get(ctx, presetSecretName, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
	})

	Context("When deleting an Instance with a local backup volume configured", func() {
		const (
			backupResourceName = "test-backup-resource"
			backupSecretName   = backupResourceName + "-user-sysdba"
		)

		ctx := context.Background()
		backupTypeNamespacedName := types.NamespacedName{Name: backupResourceName, Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      backupResourceName,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Enabled: true,
						Destinations: []kubebirdv1.BackupDestinationSpec{
							{Local: &kubebirdv1.LocalBackupSpec{Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}}},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
		})

		It("blocks deletion until the Firebird pod stops, then releases the primary PVC but keeps the backup PVC", func() {
			By("the primary and backup PVCs existing after the first reconcile")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupResourceName + "-0-data", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(Succeed())
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupResourceName + "-backup", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(Succeed())

			By("deleting the Instance before any database was ever provisioned")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which blocks on stopping the StatefulSet's pod to back up its databases")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, resource)).To(Succeed())
			Expect(resource.Finalizers).To(ContainElement(finalizerName), "finalizer should not be removed until the backup completes")

			By("removing the StatefulSet, simulating it already being cleaned up, so deletion proceeds without a real pod to exec into")
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(backupTypeNamespacedName), sts)).To(Succeed())
			Expect(k8sClient.Delete(ctx, sts)).To(Succeed())

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, resource)).To(HaveOccurred())

			By("requesting deletion of the primary PVC, after backing it up since a local backup volume was configured")
			primaryPVC := &corev1.PersistentVolumeClaim{}
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backupResourceName + "-0-data", Namespace: resourceNamespace}, primaryPVC)
			if err == nil {
				// The StorageObjectInUseProtection admission plugin adds a
				// finalizer that only the (unrunning, in envtest)
				// pvc-protection controller removes, so the object may
				// still exist with a DeletionTimestamp rather than being
				// fully gone.
				Expect(primaryPVC.DeletionTimestamp).NotTo(BeNil())
			} else {
				Expect(errors.IsNotFound(err)).To(BeTrue())
			}

			By("not requesting deletion of the backup PVC itself")
			backupPVC := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupResourceName + "-backup", Namespace: resourceNamespace}, backupPVC)).To(Succeed())
			Expect(backupPVC.DeletionTimestamp).To(BeNil())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})

		It("reports the specific operation blocking deletion while stopping the pod", func() {
			By("faking a provisioned database in status, since envtest never gets a real pod ready")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, resource)).To(Succeed())
			resource.Status.Databases = []string{testDatabaseName}
			resource.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, resource)).To(Succeed())

			By("deleting the Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which blocks on stopping the StatefulSet's pod to back up its databases")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).To(HaveOccurred())

			By("reporting the Deleting phase and the specific operation blocking it")
			updated := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, updated)).To(Succeed())
			Expect(updated.Status.Phase).To(Equal(phaseDeleting))
			Expect(updated.Status.Message).To(Equal("Stopping the Firebird pod to back up its databases"))
			Expect(updated.Finalizers).To(ContainElement(finalizerName), "finalizer should not be removed until the backup completes")

			By("removing the StatefulSet, simulating it already being cleaned up, so deletion proceeds without a real pod to exec into")
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(backupTypeNamespacedName), sts)).To(Succeed())
			Expect(k8sClient.Delete(ctx, sts)).To(Succeed())

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, &kubebirdv1.Instance{})).To(HaveOccurred())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})

		It("stops the pod, runs the database backup Pod, and releases storage once it succeeds", func() {
			By("faking a provisioned database in status, since envtest never gets a real pod ready")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, resource)).To(Succeed())
			resource.Status.Databases = []string{testDatabaseName}
			resource.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, resource)).To(Succeed())

			By("deleting the Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which scales the StatefulSet to zero replicas")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(backupTypeNamespacedName), sts)).To(Succeed())
			Expect(*sts.Spec.Replicas).To(Equal(int32(0)))

			By("faking the StatefulSet still reporting its old pod, since nothing else updates status.replicas in envtest")
			sts.Status.Replicas = 1
			Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())

			By("reconciling again, which blocks until that pod actually stops")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			updated := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, updated)).To(Succeed())
			Expect(updated.Status.Message).To(Equal("Stopping the Firebird pod to back up its databases"))

			By("faking the StatefulSet reporting the pod has actually stopped")
			sts.Status.Replicas = 0
			Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())

			By("reconciling again, which creates the database backup Pod")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, updated)).To(Succeed())
			Expect(updated.Status.Message).To(Equal("Backing up databases into the backup volume"))
			backupPodName := types.NamespacedName{Name: backupResourceName + "-database-backup", Namespace: resourceNamespace}
			backupPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, backupPodName, backupPod)).To(Succeed())
			Expect(backupPod.Spec.Containers[0].Command).To(ContainElement(ContainSubstring("gbak")))
			Expect(backupPod.Spec.Containers[0].Command).To(ContainElement(ContainSubstring(testDatabaseName)))
			var mountsPrimary, mountsBackup bool
			for _, m := range backupPod.Spec.Containers[0].VolumeMounts {
				mountsPrimary = mountsPrimary || m.Name == "primary"
				mountsBackup = mountsBackup || m.Name == "backup"
			}
			Expect(mountsPrimary).To(BeTrue(), "the backup Pod must mount the primary PVC")
			Expect(mountsBackup).To(BeTrue(), "the backup Pod must mount the backup PVC")

			By("faking the backup Pod succeeding, since envtest never actually runs it")
			backupPod.Status.Phase = corev1.PodSucceeded
			Expect(k8sClient.Status().Update(ctx, backupPod)).To(Succeed())

			By("reconciling again, which deletes the backup Pod and releases storage")
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: backupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupPodName, &corev1.Pod{})).To(HaveOccurred())
			Expect(k8sClient.Get(ctx, backupTypeNamespacedName, &kubebirdv1.Instance{})).To(HaveOccurred())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
	})

	Context("When deleting an Instance with a local backup volume configured but backupOnDelete disabled", func() {
		const (
			noBackupOnDeleteResourceName = "test-no-backup-on-delete-resource"
			noBackupOnDeleteSecretName   = noBackupOnDeleteResourceName + "-user-sysdba"
		)

		ctx := context.Background()
		noBackupOnDeleteNamespacedName := types.NamespacedName{Name: noBackupOnDeleteResourceName, Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      noBackupOnDeleteResourceName,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Enabled:        true,
						BackupOnDelete: ptr.To(false),
						Destinations: []kubebirdv1.BackupDestinationSpec{
							{Local: &kubebirdv1.LocalBackupSpec{Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}}},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noBackupOnDeleteNamespacedName})
			Expect(err).NotTo(HaveOccurred())
		})

		It("releases the primary PVC in a single reconcile, without stopping the pod to back anything up first", func() {
			By("the primary and backup PVCs existing after the first reconcile")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteResourceName + "-0-data", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(Succeed())
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteResourceName + "-backup", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(Succeed())

			By("faking a provisioned database in status, since envtest never gets a real pod ready")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, noBackupOnDeleteNamespacedName, resource)).To(Succeed())
			resource.Status.Databases = []string{testDatabaseName}
			resource.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, resource)).To(Succeed())

			By("deleting the Instance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which completes deletion immediately since backupOnDelete is false")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noBackupOnDeleteNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, noBackupOnDeleteNamespacedName, resource)).To(HaveOccurred())

			By("never scaling the StatefulSet down to back anything up")
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(noBackupOnDeleteNamespacedName), sts)).To(Succeed())
			Expect(*sts.Spec.Replicas).To(Equal(int32(1)))

			By("never creating a database backup Pod")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteResourceName + "-database-backup", Namespace: resourceNamespace},
				&corev1.Pod{})).To(HaveOccurred())

			By("requesting deletion of the primary PVC despite backupOnDelete being false")
			primaryPVC := &corev1.PersistentVolumeClaim{}
			err = k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteResourceName + "-0-data", Namespace: resourceNamespace}, primaryPVC)
			if err == nil {
				// The StorageObjectInUseProtection admission plugin adds a
				// finalizer that only the (unrunning, in envtest)
				// pvc-protection controller removes, so the object may
				// still exist with a DeletionTimestamp rather than being
				// fully gone.
				Expect(primaryPVC.DeletionTimestamp).NotTo(BeNil())
			} else {
				Expect(errors.IsNotFound(err)).To(BeTrue())
			}

			By("not requesting deletion of the backup PVC itself")
			backupPVC := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteResourceName + "-backup", Namespace: resourceNamespace}, backupPVC)).To(Succeed())
			Expect(backupPVC.DeletionTimestamp).To(BeNil())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupOnDeleteSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
	})

	Context("When deleting an Instance without backup enabled", func() {
		const (
			noBackupResourceName = "test-no-backup-resource"
			noBackupSecretName   = noBackupResourceName + "-user-sysdba"
		)

		ctx := context.Background()
		noBackupTypeNamespacedName := types.NamespacedName{Name: noBackupResourceName, Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      noBackupResourceName,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noBackupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
		})

		It("releases the primary PVC in a single reconcile, without stopping the pod to back anything up first", func() {
			By("the primary PVC existing after the first reconcile")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupResourceName + "-0-data", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(Succeed())

			By("deleting the Instance before any database was ever provisioned")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, noBackupTypeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which completes deletion immediately since there's no backup to run first")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noBackupTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, noBackupTypeNamespacedName, resource)).To(HaveOccurred())

			By("requesting deletion of the primary PVC even though backup was never enabled")
			primaryPVC := &corev1.PersistentVolumeClaim{}
			err = k8sClient.Get(ctx, types.NamespacedName{Name: noBackupResourceName + "-0-data", Namespace: resourceNamespace}, primaryPVC)
			if err == nil {
				// The StorageObjectInUseProtection admission plugin adds a
				// finalizer that only the (unrunning, in envtest)
				// pvc-protection controller removes, so the object may
				// still exist with a DeletionTimestamp rather than being
				// fully gone.
				Expect(primaryPVC.DeletionTimestamp).NotTo(BeNil())
			} else {
				Expect(errors.IsNotFound(err)).To(BeTrue())
			}

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noBackupSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
	})

	Context("When backup is enabled but spec.backup.destinations has no local entry", func() {
		const (
			noLocalResourceName = "test-backup-no-local-resource"
			noLocalSecretName   = noLocalResourceName + "-user-sysdba"
		)

		ctx := context.Background()
		noLocalTypeNamespacedName := types.NamespacedName{Name: noLocalResourceName, Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      noLocalResourceName,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Enabled:      true,
						Destinations: []kubebirdv1.BackupDestinationSpec{{}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noLocalTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
		})

		It("never creates a backup PVC, and deletes cleanly in a single reconcile with nothing to back up into", func() {
			By("enabled being true not by itself creating a backup PVC, since spec.backup.destinations has no local entry")
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noLocalResourceName + "-backup", Namespace: resourceNamespace},
				&corev1.PersistentVolumeClaim{})).To(HaveOccurred())

			By("deleting the Instance before any database was ever provisioned")
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, noLocalTypeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("reconciling once, which completes deletion immediately since there is no backup volume to back up into or release")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: noLocalTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, noLocalTypeNamespacedName, resource)).To(HaveOccurred())

			By("Cleanup the SYSDBA Secret")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: noLocalSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})
	})

	Context("When spec.backup.retention has a frequency enabled", func() {
		const (
			retentionResourceName = "test-retention-resource"
			retentionSecretName   = retentionResourceName + "-user-sysdba"
		)

		ctx := context.Background()
		retentionTypeNamespacedName := types.NamespacedName{Name: retentionResourceName, Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		BeforeEach(func() {
			clientSet, err := kubernetes.NewForConfig(cfg)
			Expect(err).NotTo(HaveOccurred())
			controllerReconciler = &InstanceReconciler{
				Client:     k8sClient,
				Scheme:     k8sClient.Scheme(),
				RestConfig: cfg,
				ClientSet:  clientSet,
			}

			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Name:      retentionResourceName,
					Namespace: resourceNamespace,
				},
				Spec: kubebirdv1.InstanceSpec{
					Image:   testImage,
					Version: testVersion,
					Databases: []kubebirdv1.DatabaseSpec{
						{Name: testDatabaseName},
					},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Enabled: true,
						Destinations: []kubebirdv1.BackupDestinationSpec{
							{Local: &kubebirdv1.LocalBackupSpec{Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}}},
						},
						// Skips the delete-time backup/pod-stop dance
						// (covered by the earlier backup Contexts) so
						// this Context's AfterEach can clean up in a
						// single reconcile; orthogonal to what's under
						// test here.
						BackupOnDelete: ptr.To(false),
						Retention:      kubebirdv1.RetentionSpec{Hour: "2h"},
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())

			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: retentionTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())

			By("faking the StatefulSet pod as ready and the database as already provisioned, since envtest never runs a real pod")
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(retentionTypeNamespacedName), sts)).To(Succeed())
			sts.Status.Replicas = 1
			sts.Status.ReadyReplicas = 1
			Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())

			Expect(k8sClient.Get(ctx, retentionTypeNamespacedName, resource)).To(Succeed())
			resource.Status.Databases = []string{testDatabaseName}
			resource.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, resource)).To(Succeed())
		})

		AfterEach(func() {
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, retentionTypeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			// envtest never runs real garbage collection, so the
			// StatefulSet's owner reference alone wouldn't remove it (or
			// the ReadyReplicas/Replicas this Context's BeforeEach fakes
			// on it) once the Instance is gone; deleting it explicitly
			// keeps that faked status from leaking into the next It's
			// fresh Instance of the same name. Likewise for the hourly
			// backup CronJob an It may have created.
			sts := &appsv1.StatefulSet{}
			if err := k8sClient.Get(ctx, primaryMemberKey(retentionTypeNamespacedName), sts); err == nil {
				Expect(k8sClient.Delete(ctx, sts)).To(Succeed())
			}
			cronJobName := types.NamespacedName{Name: retentionResourceName + "-backup-hour", Namespace: resourceNamespace}
			if err := k8sClient.Get(ctx, cronJobName, &batchv1.CronJob{}); err == nil {
				Expect(k8sClient.Delete(ctx, &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{
					Name: cronJobName.Name, Namespace: cronJobName.Namespace}})).To(Succeed())
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: retentionTypeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, retentionTypeNamespacedName, &kubebirdv1.Instance{})).To(HaveOccurred())

			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: retentionSecretName, Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
		})

		It("builds an hourly CronJob that backs up over the network via fbsvcmgr and prunes expired backups through the backup PVC", func() {
			// Calls mutateScheduledBackupCronJob directly rather than
			// going through Reconcile/reconcileScheduledBackups: the
			// latter first execs "mkdir -p" into the instance's own live
			// pod (see reconcileScheduledBackupCronJob) before creating a
			// frequency's CronJob for the first time, which envtest can't
			// satisfy since it never runs a real StatefulSet pod to exec
			// into. This still exercises the actual production code that
			// builds the CronJob, just not the exec-dependent step
			// around it — that round-trip needs a real cluster (e2e)
			// instead.
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, retentionTypeNamespacedName, resource)).To(Succeed())

			var hour backupFrequency
			for _, freq := range backupFrequencies {
				if freq.name == backupFrequencyHour {
					hour = freq
				}
			}

			cronJob := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{
				Name:      retentionResourceName + "-backup-hour",
				Namespace: resourceNamespace,
			}}
			Expect(controllerReconciler.mutateScheduledBackupCronJob(cronJob, resource, hour)).To(Succeed())
			Expect(cronJob.OwnerReferences).NotTo(BeEmpty())
			Expect(cronJob.Spec.Schedule).To(Equal("0 * * * *"))
			Expect(cronJob.Spec.ConcurrencyPolicy).To(Equal(batchv1.ForbidConcurrent))
			Expect(cronJob.Spec.JobTemplate.Spec.ActiveDeadlineSeconds).To(HaveValue(Equal(int64(6*60*60))),
				"a hung backup must not block its CronJob forever")

			command := cronJob.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Command
			Expect(command).To(ContainElement(ContainSubstring("fbsvcmgr")))
			Expect(command).To(ContainElement(ContainSubstring("-action_backup")))
			Expect(command).To(ContainElement(ContainSubstring(retentionResourceName + "/3050:service_mgr")))
			Expect(command).To(ContainElement(ContainSubstring(testDatabaseName[:len(testDatabaseName)-len(".fdb")] + "-$TS.fbk")))
			Expect(command).NotTo(ContainElement(ContainSubstring("security3-$TS.fbk")),
				"the security database can't be backed up while the server has it open, neither locally nor remotely, so it's deliberately excluded")
			Expect(command).NotTo(ContainElement(ContainSubstring("gzip")),
				"the Job only gzips its backups when spec.backup.compress is true")

			Expect(command).To(ContainElement(ContainSubstring(`CUTOFF=$(date -u -d "2 hours ago"`)),
				"the Job prunes backups older than spec.backup.retention.hour itself, right after taking a new one")

			podSpec := cronJob.Spec.JobTemplate.Spec.Template.Spec
			Expect(podSpec.Volumes).To(HaveLen(1))
			Expect(podSpec.Volumes[0].PersistentVolumeClaim).NotTo(BeNil())
			Expect(podSpec.Volumes[0].PersistentVolumeClaim.ClaimName).To(Equal(retentionResourceName+"-backup"),
				"the Job mounts only the backup PVC, to prune expired backups there")
			Expect(podSpec.Containers[0].VolumeMounts).To(ContainElement(
				corev1.VolumeMount{Name: backupVolumeName, MountPath: backupDataMountPath}))

			Expect(podSpec.Affinity).NotTo(BeNil())
			Expect(podSpec.Affinity.PodAffinity).NotTo(BeNil())
			terms := podSpec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution
			Expect(terms).To(HaveLen(1))
			Expect(terms[0].TopologyKey).To(Equal("kubernetes.io/hostname"))
			Expect(terms[0].LabelSelector.MatchLabels).To(Equal(firebirdPodSelector(retentionResourceName)),
				"the backup PVC is ReadWriteOnce, so the Job must land on the Firebird pod's own node")

			var hasPasswordEnv bool
			for _, e := range cronJob.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env {
				hasPasswordEnv = hasPasswordEnv || e.Name == "SYSDBA_PASSWORD"
			}
			Expect(hasPasswordEnv).To(BeTrue())
		})

		It("fails clearly, without creating a CronJob, when the Firebird pod isn't reachable to prepare its backup directory", func() {
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: retentionTypeNamespacedName})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failed to create backup directory"))

			cronJobName := types.NamespacedName{Name: retentionResourceName + "-backup-hour", Namespace: resourceNamespace}
			Expect(k8sClient.Get(ctx, cronJobName, &batchv1.CronJob{})).To(HaveOccurred(),
				"no CronJob should be created before its backup directory is prepared")
		})
	})

	Context("When validating spec.backup.mode", func() {
		ctx := context.Background()

		instanceWithMode := func(name string, mode kubebirdv1.BackupModeSpec, retention kubebirdv1.RetentionSpec) *kubebirdv1.Instance {
			return &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:     testImage,
					Version:   testVersion,
					Databases: []kubebirdv1.DatabaseSpec{{Name: testDatabaseName}},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{Mode: mode, Retention: retention},
				},
			}
		}

		It("rejects mode.incremental unless mode.type is physical", func() {
			err := k8sClient.Create(ctx, instanceWithMode("test-mode-logical-incremental",
				kubebirdv1.BackupModeSpec{Type: kubebirdv1.BackupModeLogical, Incremental: true},
				kubebirdv1.RetentionSpec{Day: "3d"}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mode.incremental requires mode.type to be physical"))
		})

		It("rejects mode.incremental with more than one retention frequency enabled", func() {
			err := k8sClient.Create(ctx, instanceWithMode("test-mode-incremental-two",
				kubebirdv1.BackupModeSpec{Type: kubebirdv1.BackupModePhysical, Incremental: true},
				kubebirdv1.RetentionSpec{Hour: "6h", Day: "3d"}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("retention can enable at most one frequency when mode.incremental is true"))
		})

		It("accepts mode.incremental with one frequency enabled and the others zero, and physical backups on several frequencies", func() {
			for name, instance := range map[string]*kubebirdv1.Instance{
				"test-mode-incremental-one": instanceWithMode("test-mode-incremental-one",
					kubebirdv1.BackupModeSpec{Type: kubebirdv1.BackupModePhysical, Incremental: true},
					kubebirdv1.RetentionSpec{Hour: "0h", Day: "3d", Week: "00w"}),
				"test-mode-physical-many": instanceWithMode("test-mode-physical-many",
					kubebirdv1.BackupModeSpec{Type: kubebirdv1.BackupModePhysical},
					kubebirdv1.RetentionSpec{Hour: "6h", Day: "3d"}),
			} {
				Expect(k8sClient.Create(ctx, instance)).To(Succeed(), name)
				Expect(k8sClient.Delete(ctx, instance)).To(Succeed(), name)
			}
		})
	})

	Context("When validating spec.backup.source", func() {
		ctx := context.Background()

		instanceWithSource := func(name string, source kubebirdv1.BackupSource, modeType kubebirdv1.BackupModeType) *kubebirdv1.Instance {
			return &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:     testImage,
					Version:   testFirebird4Version,
					Databases: []kubebirdv1.DatabaseSpec{{Name: testDatabaseName}},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Source:    source,
						Mode:      kubebirdv1.BackupModeSpec{Type: modeType},
						Retention: kubebirdv1.RetentionSpec{Day: "3d"},
					},
				},
			}
		}

		It("defaults source to primary", func() {
			instance := instanceWithSource("test-source-default", "", "")
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(instance.Spec.Backup.Source).To(Equal(kubebirdv1.BackupSourcePrimary))
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("rejects source replica with mode.type physical", func() {
			err := k8sClient.Create(ctx, instanceWithSource("test-source-replica-physical",
				kubebirdv1.BackupSourceReplica, kubebirdv1.BackupModePhysical))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("source replica needs mode.type logical"))
		})

		It("rejects a source other than primary or replica", func() {
			err := k8sClient.Create(ctx, instanceWithSource("test-source-other", "secondary", ""))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.backup.source"))
		})

		It("accepts source replica with mode.type logical, or left to its default, and source primary with physical", func() {
			for name, instance := range map[string]*kubebirdv1.Instance{
				"test-source-replica-logical": instanceWithSource("test-source-replica-logical",
					kubebirdv1.BackupSourceReplica, kubebirdv1.BackupModeLogical),
				"test-source-replica-default": instanceWithSource("test-source-replica-default",
					kubebirdv1.BackupSourceReplica, ""),
				"test-source-primary-physical": instanceWithSource("test-source-primary-physical",
					kubebirdv1.BackupSourcePrimary, kubebirdv1.BackupModePhysical),
			} {
				Expect(k8sClient.Create(ctx, instance)).To(Succeed(), name)
				Expect(k8sClient.Delete(ctx, instance)).To(Succeed(), name)
			}
		})
	})

	Context("When validating an s3 backup destination", func() {
		ctx := context.Background()

		local := kubebirdv1.BackupDestinationSpec{Local: &kubebirdv1.LocalBackupSpec{
			Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
		}}
		s3 := func(bucket string) kubebirdv1.BackupDestinationSpec {
			return kubebirdv1.BackupDestinationSpec{S3: &kubebirdv1.S3BackupSpec{Bucket: bucket}}
		}
		instanceWithDestinations := func(name string, destinations ...kubebirdv1.BackupDestinationSpec) *kubebirdv1.Instance {
			return &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:     testImage,
					Version:   testVersion,
					Databases: []kubebirdv1.DatabaseSpec{{Name: testDatabaseName}},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{Enabled: true, Destinations: destinations},
				},
			}
		}

		It("accepts an s3 destination without a local one", func() {
			instance := instanceWithDestinations("test-s3-no-local", s3("kubebird"))
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("rejects physical backups streamed to an s3 destination without a local one", func() {
			instance := instanceWithDestinations("test-s3-physical", s3("kubebird"))
			instance.Spec.Backup.Mode.Type = kubebirdv1.BackupModePhysical
			err := k8sClient.Create(ctx, instance)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("mode.type physical needs a local destination"))

			instance = instanceWithDestinations("test-s3-physical", local, s3("kubebird"))
			instance.Spec.Backup.Mode.Type = kubebirdv1.BackupModePhysical
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("rejects two s3 destinations", func() {
			err := k8sClient.Create(ctx, instanceWithDestinations("test-s3-two", local, s3("kubebird"), s3("other")))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("at most one s3 destination can be configured"))
		})

		It("rejects a bucket name S3 doesn't allow", func() {
			for _, bucket := range []string{"kb", "Kubebird", "-kubebird"} {
				err := k8sClient.Create(ctx, instanceWithDestinations("test-s3-bucket", local, s3(bucket)))
				Expect(err).To(HaveOccurred(), bucket)
				Expect(err.Error()).To(ContainSubstring("bucket"), bucket)
			}
		})

		It("accepts an s3 destination next to a local one", func() {
			instance := instanceWithDestinations("test-s3-valid", local, kubebirdv1.BackupDestinationSpec{S3: &kubebirdv1.S3BackupSpec{
				Endpoint:       "http://silo.example.com:9000",
				Bucket:         "kubebird-backups",
				Prefix:         "prod/test",
				Region:         "eu-west-1",
				ForcePathStyle: true,
			}})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})
	})

	Context("When validating spec.replicas and spec.replication", func() {
		ctx := context.Background()

		const replicationVersion = "4.0.3"

		volume := kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}
		instanceWithReplicas := func(name, version string, replicas int32, replication kubebirdv1.ReplicationSpec) *kubebirdv1.Instance {
			return &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:       testImage,
					Version:     version,
					Databases:   []kubebirdv1.DatabaseSpec{{Name: testDatabaseName}},
					Storage:     kubebirdv1.StorageSpec{Primary: volume},
					Replicas:    replicas,
					Replication: replication,
				},
			}
		}

		It("rejects replicas on Firebird 3, and accepts none there", func() {
			err := k8sClient.Create(ctx, instanceWithReplicas("test-replicas-fb3", testVersion, 1, kubebirdv1.ReplicationSpec{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("replicas needs Firebird 4.0 or later"))

			instance := instanceWithReplicas("test-replicas-fb3-none", testVersion, 0, kubebirdv1.ReplicationSpec{})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("rejects more than 8 replicas", func() {
			err := k8sClient.Create(ctx, instanceWithReplicas("test-replicas-many", replicationVersion, 9, kubebirdv1.ReplicationSpec{}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.replicas"))
		})

		It("requires replication.async exactly when replication.mode is async", func() {
			err := k8sClient.Create(ctx, instanceWithReplicas("test-replicas-async-missing", replicationVersion, 1,
				kubebirdv1.ReplicationSpec{Mode: kubebirdv1.ReplicationModeAsync}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("replication.async must be set exactly when replication.mode is async"))

			err = k8sClient.Create(ctx, instanceWithReplicas("test-replicas-sync-async", replicationVersion, 1,
				kubebirdv1.ReplicationSpec{Async: &kubebirdv1.AsyncReplicationSpec{Storage: volume}}))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("replication.async must be set exactly when replication.mode is async"))
		})

		It("defaults replication.mode to sync, async.archiveTimeoutSeconds to 60 and async.maxPendingSegments to 64", func() {
			syncInstance := instanceWithReplicas("test-replicas-sync", replicationVersion, 2,
				kubebirdv1.ReplicationSpec{Storage: &volume})
			Expect(k8sClient.Create(ctx, syncInstance)).To(Succeed())
			Expect(syncInstance.Spec.Replication.Mode).To(Equal(kubebirdv1.ReplicationModeSync))
			Expect(k8sClient.Delete(ctx, syncInstance)).To(Succeed())

			asyncInstance := instanceWithReplicas("test-replicas-async", replicationVersion, 1, kubebirdv1.ReplicationSpec{
				Mode:  kubebirdv1.ReplicationModeAsync,
				Async: &kubebirdv1.AsyncReplicationSpec{Storage: volume},
			})
			Expect(k8sClient.Create(ctx, asyncInstance)).To(Succeed())
			Expect(asyncInstance.Spec.Replication.Async.ArchiveTimeoutSeconds).To(Equal(int32(60)))
			Expect(asyncInstance.Spec.Replication.Async.MaxPendingSegments).To(Equal(int32(64)))
			Expect(k8sClient.Delete(ctx, asyncInstance)).To(Succeed())
		})

		It("defaults replication.failover to enabled after 5m, and refuses less than 1m or an invalid duration", func() {
			instance := instanceWithReplicas("test-replicas-failover", replicationVersion, 1,
				kubebirdv1.ReplicationSpec{Failover: kubebirdv1.FailoverSpec{Enabled: ptr.To(true)}})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(instance.Spec.Replication.Failover.After.Duration).To(Equal(5 * time.Minute))
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())

			instance = instanceWithReplicas("test-replicas-failover-after", replicationVersion, 1,
				kubebirdv1.ReplicationSpec{Failover: kubebirdv1.FailoverSpec{After: &metav1.Duration{Duration: 90 * time.Second}}})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			Expect(instance.Spec.Replication.Failover.Enabled).To(HaveValue(BeTrue()))
			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())

			for _, after := range []string{"59s", "soon"} {
				raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(
					instanceWithReplicas("test-replicas-failover-bad", replicationVersion, 1, kubebirdv1.ReplicationSpec{}))
				Expect(err).NotTo(HaveOccurred())
				Expect(unstructured.SetNestedField(raw, after, "spec", "replication", "failover", "after")).To(Succeed())
				u := &unstructured.Unstructured{Object: raw}
				u.SetGroupVersionKind(kubebirdv1.GroupVersion.WithKind("Instance"))
				err = k8sClient.Create(ctx, u)
				Expect(err).To(HaveOccurred(), after)
				Expect(err.Error()).To(ContainSubstring("spec.replication.failover.after"))
			}
		})

		It("refuses async.maxPendingSegments below 1", func() {
			instance := instanceWithReplicas("test-replicas-async-segments", replicationVersion, 1, kubebirdv1.ReplicationSpec{
				Mode:  kubebirdv1.ReplicationModeAsync,
				Async: &kubebirdv1.AsyncReplicationSpec{Storage: volume},
			})
			raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(instance)
			Expect(err).NotTo(HaveOccurred())
			// 0 would be dropped by omitempty, so it's set on the unstructured object.
			Expect(unstructured.SetNestedField(raw, int64(0), "spec", "replication", "async", "maxPendingSegments")).To(Succeed())
			u := &unstructured.Unstructured{Object: raw}
			u.SetGroupVersionKind(kubebirdv1.GroupVersion.WithKind("Instance"))
			err = k8sClient.Create(ctx, u)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("maxPendingSegments"))
		})

		It("refuses changing replication.mode while replicas is greater than 0, and allows it once scaled to 0", func() {
			// No replication section at all: the mode is the implicit sync.
			instance := instanceWithReplicas("test-replicas-mode-change", replicationVersion, 1, kubebirdv1.ReplicationSpec{})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())

			toAsync := func(instance *kubebirdv1.Instance) {
				instance.Spec.Replication.Mode = kubebirdv1.ReplicationModeAsync
				instance.Spec.Replication.Async = &kubebirdv1.AsyncReplicationSpec{Storage: volume}
			}
			changed := instance.DeepCopy()
			toAsync(changed)
			err := k8sClient.Update(ctx, changed)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("replication.mode can't change while replicas is greater than 0"))

			// Scaling to 0 and switching in the same update is still refused.
			changed = instance.DeepCopy()
			changed.Spec.Replicas = 0
			toAsync(changed)
			Expect(k8sClient.Update(ctx, changed)).NotTo(Succeed())

			instance.Spec.Replicas = 0
			Expect(k8sClient.Update(ctx, instance)).To(Succeed())
			toAsync(instance)
			Expect(k8sClient.Update(ctx, instance)).To(Succeed())
			instance.Spec.Replicas = 1
			Expect(k8sClient.Update(ctx, instance)).To(Succeed())

			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("keeps spec.affinity as given", func() {
			instance := instanceWithReplicas("test-affinity", replicationVersion, 1, kubebirdv1.ReplicationSpec{})
			instance.Spec.Affinity = testAntiAffinity(instance.Name)
			want := instance.Spec.Affinity.DeepCopy()
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())

			fetched := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(instance), fetched)).To(Succeed())
			Expect(fetched.Spec.Affinity).To(Equal(want))

			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})

		It("scales spec.replicas through the scale subresource", func() {
			instance := instanceWithReplicas("test-replicas-scale", replicationVersion, 1, kubebirdv1.ReplicationSpec{})
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())

			scale := &autoscalingv1.Scale{}
			Expect(k8sClient.SubResource("scale").Get(ctx, instance, scale)).To(Succeed())
			Expect(scale.Spec.Replicas).To(Equal(int32(1)))

			scale.Spec.Replicas = 3
			Expect(k8sClient.SubResource("scale").Update(ctx, instance, client.WithSubResourceBody(scale))).To(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(instance), instance)).To(Succeed())
			Expect(instance.Spec.Replicas).To(Equal(int32(3)))

			Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
		})
	})

	Context("When spec.authentication declares regular users", func() {
		ctx := context.Background()

		instanceWithUsers := func(name string, auth kubebirdv1.AuthenticationSpec, owner string) *kubebirdv1.Instance {
			return &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:     testImage,
					Version:   testVersion,
					Databases: []kubebirdv1.DatabaseSpec{{Name: testDatabaseName, Owner: owner}},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Authentication: auth,
				},
			}
		}

		DescribeTable("rejects an invalid authentication or owner",
			func(name string, auth kubebirdv1.AuthenticationSpec, owner, message string) {
				err := k8sClient.Create(ctx, instanceWithUsers(name, auth, owner))
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(message))
			},
			Entry("an owner not declared in authentication", "test-users-undeclared",
				kubebirdv1.AuthenticationSpec{testUserName: {}}, "otherUser",
				"databases[].owner must be sysdba or a user declared in authentication"),
			Entry("an owner spelled differently from its key", "test-users-recased",
				kubebirdv1.AuthenticationSpec{testUserName: {}}, strings.ToUpper(testUserName),
				"databases[].owner must be sysdba or a user declared in authentication"),
			Entry("an owner with no authentication at all", "test-users-no-auth",
				nil, testUserName,
				"databases[].owner must be sysdba or a user declared in authentication"),
			Entry("a key that isn't a Firebird user name", "test-users-bad-key",
				kubebirdv1.AuthenticationSpec{"bad-name": {}}, "",
				"authentication keys must be Firebird user names"),
			Entry("SYSDBA under a key other than sysdba", "test-users-upper-sysdba",
				kubebirdv1.AuthenticationSpec{sysdbaUsername: {}}, "",
				"SYSDBA must be configured with the lowercase key sysdba"),
			Entry("two keys differing only in case", "test-users-case-dup",
				kubebirdv1.AuthenticationSpec{testUserName: {}, strings.ToUpper(testUserName): {}}, "",
				"authentication keys must differ in more than letter case"),
		)

		It("accepts sysdba or a declared user as owner", func() {
			for name, instance := range map[string]*kubebirdv1.Instance{
				"test-users-owner-sysdba": instanceWithUsers("test-users-owner-sysdba", nil, sysdbaUsername),
				"test-users-owner-user": instanceWithUsers("test-users-owner-user",
					kubebirdv1.AuthenticationSpec{testUserName: {}}, testUserName),
			} {
				Expect(k8sClient.Create(ctx, instance)).To(Succeed(), name)
				Expect(k8sClient.Delete(ctx, instance)).To(Succeed(), name)
			}
		})

		It("refuses to change a database's owner", func() {
			instance := instanceWithUsers("test-users-owner-change",
				kubebirdv1.AuthenticationSpec{testUserName: {}}, "")
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, instance)).To(Succeed()) })

			instance.Spec.Databases[0].Owner = testUserName
			err := k8sClient.Update(ctx, instance)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("owner can't be changed"))

			By("still allowing a new database with an owner")
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(instance), instance)).To(Succeed())
			instance.Spec.Databases = append(instance.Spec.Databases,
				kubebirdv1.DatabaseSpec{Name: "owned.fdb", Owner: testUserName})
			Expect(k8sClient.Update(ctx, instance)).To(Succeed())
		})

		It("creates a Secret with a generated password for a regular user, and requires a referenced one to exist", func() {
			const name = "test-users-secrets"
			key := types.NamespacedName{Name: name, Namespace: resourceNamespace}
			instance := instanceWithUsers(name, kubebirdv1.AuthenticationSpec{
				testReportUserName: {},
				"external":         {SecretRef: name + "-external-preset"},
			}, testReportUserName)
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
			controllerReconciler := &InstanceReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			DeferCleanup(func() {
				Expect(k8sClient.Delete(ctx, instance)).To(Succeed())
				_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
				Expect(err).NotTo(HaveOccurred())
				for _, secret := range []string{name + "-user-sysdba", name + "-user-report-reader", name + "-external-preset"} {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{Name: secret, Namespace: resourceNamespace},
					}))).To(Succeed())
				}
			})

			By("failing while the referenced Secret is missing")
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(name + "-external-preset"))
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-external-preset", Namespace: resourceNamespace},
				&corev1.Secret{})).To(HaveOccurred(), "a referenced Secret must never be auto-created")

			By("generating the regular user's Secret, named after the user")
			secret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name + "-user-report-reader", Namespace: resourceNamespace}, secret)).To(Succeed())
			Expect(secret.Data).To(HaveKeyWithValue("username", []byte(testReportUserName)))
			Expect(secret.Data["password"]).NotTo(BeEmpty())
			Expect(secret.Labels).To(HaveKeyWithValue("kubebird.github.io/instance", name))
			Expect(secret.OwnerReferences).To(BeEmpty(), "a user Secret must not be owned by the Instance, so it survives deletion")

			By("succeeding once the referenced Secret exists")
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-external-preset", Namespace: resourceNamespace},
				StringData: map[string]string{"password": "preset-password"},
			})).To(Succeed())
			_, err = controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("When spec.version changes", func() {
		const (
			upgradeResourceName = "test-upgrade-resource"
			upgradeFromVersion  = "4.0.3"
		)

		ctx := context.Background()
		upgradeNamespacedName := types.NamespacedName{Name: upgradeResourceName, Namespace: resourceNamespace}
		primaryPVCKey := types.NamespacedName{Name: upgradeResourceName + "-0-data", Namespace: resourceNamespace}
		var controllerReconciler *InstanceReconciler

		reconcileOnce := func() (reconcile.Result, error) {
			return controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: upgradeNamespacedName})
		}
		setVersion := func(version string) {
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, upgradeNamespacedName, resource)).To(Succeed())
			resource.Spec.Version = version
			Expect(k8sClient.Update(ctx, resource)).To(Succeed())
		}
		statefulSetImage := func() string {
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(upgradeNamespacedName), sts)).To(Succeed())
			return sts.Spec.Template.Spec.Containers[0].Image
		}
		getInstance := func() *kubebirdv1.Instance {
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, upgradeNamespacedName, resource)).To(Succeed())
			return resource
		}

		BeforeEach(func() {
			controllerReconciler = &InstanceReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			resource := &kubebirdv1.Instance{
				ObjectMeta: metav1.ObjectMeta{Name: upgradeResourceName, Namespace: resourceNamespace},
				Spec: kubebirdv1.InstanceSpec{
					Image:     testImage,
					Version:   upgradeFromVersion,
					Databases: []kubebirdv1.DatabaseSpec{{Name: testDatabaseName}},
					Storage: kubebirdv1.StorageSpec{
						Primary: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")},
					},
					Backup: kubebirdv1.BackupSpec{
						Enabled: true,
						Destinations: []kubebirdv1.BackupDestinationSpec{
							{Local: &kubebirdv1.LocalBackupSpec{Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}}},
						},
						// Keeps AfterEach's cleanup to a single reconcile;
						// the delete-time backup is covered by the
						// earlier Contexts.
						BackupOnDelete: ptr.To(false),
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			_, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(statefulSetImage()).To(Equal(testImage + ":" + upgradeFromVersion))
		})

		AfterEach(func() {
			resource := &kubebirdv1.Instance{}
			Expect(k8sClient.Get(ctx, upgradeNamespacedName, resource)).To(Succeed())
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
			_, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, upgradeNamespacedName, &kubebirdv1.Instance{})).To(HaveOccurred())

			// envtest runs no garbage collector, nor the pvc-protection
			// controller: remove what an It may have left behind, so the
			// next It's Instance of the same name starts clean.
			for _, obj := range []client.Object{
				&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: upgradeResourceName + "-0", Namespace: resourceNamespace}},
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: upgradeResourceName + "-0-0", Namespace: resourceNamespace}},
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: upgradeResourceName + "-database-backup", Namespace: resourceNamespace}},
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: upgradeResourceName + "-user-sysdba", Namespace: resourceNamespace}},
			} {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, obj))).To(Succeed())
			}
			for _, name := range []string{upgradeResourceName + "-0-data", upgradeResourceName + "-backup"} {
				pvc := &corev1.PersistentVolumeClaim{}
				if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: resourceNamespace}, pvc); err == nil {
					pvc.Finalizers = nil
					Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pvc))).To(Succeed())
				}
			}
		})

		It("just moves the StatefulSet to another release of the same major version, in either direction", func() {
			for _, version := range []string{"4.0.5", upgradeFromVersion} {
				setVersion(version)
				_, err := reconcileOnce()
				Expect(err).NotTo(HaveOccurred())
				Expect(statefulSetImage()).To(Equal(testImage + ":" + version))
				Expect(getInstance().Status.Upgrade).To(BeNil())
				Expect(k8sClient.Get(ctx, primaryPVCKey, &corev1.PersistentVolumeClaim{})).To(Succeed())
			}
		})

		It("refuses to downgrade to an older major version, leaving the StatefulSet alone", func() {
			setVersion(testVersion)
			_, err := reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("downgrading Firebird from 4.0.3 to 3.0.14 isn't supported"))
			Expect(statefulSetImage()).To(Equal(testImage + ":" + upgradeFromVersion))
			updated := getInstance()
			Expect(updated.Status.Upgrade).To(BeNil())
			Expect(updated.Status.Error).To(ContainSubstring("isn't supported"))
		})

		It("refuses to upgrade to a newer major version without a backup destination", func() {
			resource := getInstance()
			resource.Spec.Backup.Enabled = false
			resource.Spec.Backup.Destinations = nil
			resource.Spec.Version = testFirebird5Version
			Expect(k8sClient.Update(ctx, resource)).To(Succeed())

			_, err := reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("needs a backup destination"))
			Expect(statefulSetImage()).To(Equal(testImage + ":" + upgradeFromVersion))
		})

		It("backs up with the old version, releases the storage, then restores onto the new one", func() {
			By("faking a provisioned database, since envtest never gets a real pod ready")
			resource := getInstance()
			resource.Status.Databases = []string{testDatabaseName}
			resource.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, resource)).To(Succeed())

			By("upgrading to the next major version, which records the upgrade and stops the pod")
			setVersion(testFirebird5Version)
			result, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred(), "waiting on the cluster isn't a reconcile failure")
			Expect(result.RequeueAfter).To(BeNumerically(">", 0))
			updated := getInstance()
			Expect(updated.Status.Upgrade).To(Equal(&kubebirdv1.UpgradeStatus{
				FromVersion: upgradeFromVersion, ToVersion: testFirebird5Version, Stage: kubebirdv1.UpgradeStageBackingUp,
			}))
			Expect(updated.Status.Phase).To(Equal(phaseUpgrading))
			Expect(updated.Status.Error).To(BeEmpty())
			Expect(updated.Status.Message).To(ContainSubstring("stopping the Firebird pod"))
			sts := &appsv1.StatefulSet{}
			Expect(k8sClient.Get(ctx, primaryMemberKey(upgradeNamespacedName), sts)).To(Succeed())
			Expect(*sts.Spec.Replicas).To(Equal(int32(0)))
			Expect(statefulSetImage()).To(Equal(testImage+":"+upgradeFromVersion), "the old version must stay until it's backed up")

			By("backing up with the old version's own image and security database once the pod has stopped")
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			backupPodKey := types.NamespacedName{Name: upgradeResourceName + "-database-backup", Namespace: resourceNamespace}
			backupPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, backupPodKey, backupPod)).To(Succeed())
			Expect(backupPod.Spec.Containers[0].Image).To(Equal(testImage + ":" + upgradeFromVersion))
			script := backupPod.Spec.Containers[0].Command[2]
			Expect(script).To(ContainSubstring("/var/lib/firebird/data/security4.fdb"))
			Expect(script).To(ContainSubstring("/var/lib/firebird/backup/base/security4.fbk"))
			Expect(script).To(ContainSubstring(testDatabaseName))

			By("releasing the primary storage once the backup succeeded, without restarting the pod yet")
			backupPod.Status.Phase = corev1.PodSucceeded
			Expect(k8sClient.Status().Update(ctx, backupPod)).To(Succeed())
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			updated = getInstance()
			Expect(updated.Status.Upgrade.Stage).To(Equal(kubebirdv1.UpgradeStageReleasing))
			Expect(updated.Status.Databases).To(BeEmpty(), "every database must be restored on the new version")
			Expect(updated.Status.Message).To(ContainSubstring("to be released"))
			pvc := &corev1.PersistentVolumeClaim{}
			Expect(k8sClient.Get(ctx, primaryPVCKey, pvc)).To(Succeed())
			Expect(pvc.DeletionTimestamp).NotTo(BeNil())
			Expect(statefulSetImage()).To(Equal(testImage + ":" + upgradeFromVersion))

			By("starting the new version on fresh storage once the old one is gone")
			pvc.Finalizers = nil // what envtest's missing pvc-protection controller would do
			Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(getInstance().Status.Upgrade.Stage).To(Equal(kubebirdv1.UpgradeStageRestoring))
			Expect(statefulSetImage()).To(Equal(testImage + ":" + testFirebird5Version))
			Expect(k8sClient.Get(ctx, primaryMemberKey(upgradeNamespacedName), sts)).To(Succeed())
			Expect(*sts.Spec.Replicas).To(Equal(int32(1)))
			Expect(sts.Spec.Template.Spec.InitContainers[0].Command[2]).To(ContainSubstring("security5.fdb"))
			Expect(k8sClient.Get(ctx, primaryPVCKey, pvc)).To(Succeed())
			Expect(pvc.DeletionTimestamp).To(BeNil())

			By("never releasing the fresh storage again while restoring")
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, primaryPVCKey, pvc)).To(Succeed())
			Expect(pvc.DeletionTimestamp).To(BeNil())
			Expect(getInstance().Status.Phase).To(Equal(phaseUpgrading))

			By("finishing once the new version is ready with every database restored")
			sts.Status.Replicas = 1
			sts.Status.ReadyReplicas = 1
			Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      upgradeResourceName + "-0-0",
					Namespace: resourceNamespace,
					// Already detected, so reconcileFirebirdVersion
					// needs no exec into this stand-in pod.
					Labels: map[string]string{firebirdVersionLabelKey: testFirebird5Version},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: containerName, Image: testImage + ":" + testFirebird5Version}}},
			}
			Expect(k8sClient.Create(ctx, pod)).To(Succeed())
			updated = getInstance()
			updated.Status.Databases = []string{testDatabaseName}
			updated.Status.DatabaseCount = 1
			Expect(k8sClient.Status().Update(ctx, updated)).To(Succeed())
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			updated = getInstance()
			Expect(updated.Status.Upgrade).To(BeNil())
			Expect(updated.Status.Phase).To(Equal(phaseReady))
		})
	})
})

// primaryMemberKey returns the key of the primary member's StatefulSet of
// the Instance at key: a new Instance's member 0, "<name>-0".
func primaryMemberKey(key types.NamespacedName) types.NamespacedName {
	return types.NamespacedName{Name: key.Name + "-0", Namespace: key.Namespace}
}
