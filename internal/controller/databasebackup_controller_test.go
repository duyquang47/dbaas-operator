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

package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

var _ = Describe("DatabaseBackup Controller", func() {
	const (
		instanceName = "backup-test-instance"
		namespace    = "default"
	)
	ctx := context.Background()
	instanceKey := types.NamespacedName{Name: instanceName, Namespace: namespace}

	BeforeEach(func() {
		for _, secret := range []*corev1.Secret{
			{ObjectMeta: metav1.ObjectMeta{Name: "backup-superuser-secret", Namespace: namespace}, StringData: map[string]string{"username": "postgres", "password": "super-secret"}},
			{ObjectMeta: metav1.ObjectMeta{Name: "backup-demo-user-secret", Namespace: namespace}, StringData: map[string]string{"password": "demo-secret"}},
		} {
			existing := &corev1.Secret{}
			err := k8sClient.Get(ctx, types.NamespacedName{Name: secret.Name, Namespace: secret.Namespace}, existing)
			if errors.IsNotFound(err) {
				Expect(k8sClient.Create(ctx, secret)).To(Succeed())
			}
		}

		instance := &dbaasv1.DatabaseInstance{}
		err := k8sClient.Get(ctx, instanceKey, instance)
		if err != nil && errors.IsNotFound(err) {
			instance = &dbaasv1.DatabaseInstance{
				ObjectMeta: metav1.ObjectMeta{Name: instanceName, Namespace: namespace},
				Spec: dbaasv1.DatabaseInstanceSpec{
					Engine:             dbaasv1.DatabaseEnginePostgres,
					Version:            "16",
					Resources:          dbaasv1.ResourceSpec{CPU: "100m", Memory: "128Mi"},
					Storage:            dbaasv1.StorageSpec{Size: "1Gi"},
					SuperuserSecretRef: dbaasv1.SecretReference{Name: "backup-superuser-secret"},
					Database: dbaasv1.DatabaseSpec{
						Name:  "demo_db",
						Owner: dbaasv1.DatabaseOwnerSpec{Username: "demo_user", SecretRef: dbaasv1.SecretReference{Name: "backup-demo-user-secret"}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
		}
	})

	reconcileBackup := func(name string) (reconcile.Result, error) {
		r := &DatabaseBackupReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		return r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: namespace}})
	}

	It("creates a dedicated PVC and a backup Job for the pvc backend, then completes when the Job succeeds", func() {
		backup := &dbaasv1.DatabaseBackup{
			ObjectMeta: metav1.ObjectMeta{Name: "backup-pvc-test", Namespace: namespace},
			Spec: dbaasv1.DatabaseBackupSpec{
				InstanceRef: instanceName,
				Storage: dbaasv1.BackupStorageSpec{
					Backend: dbaasv1.BackupStorageBackendPVC,
					PVC:     &dbaasv1.PVCStorageSpec{Size: "1Gi"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, backup)).To(Succeed())

		_, err := reconcileBackup(backup.Name)
		Expect(err).NotTo(HaveOccurred())

		pvc := &corev1.PersistentVolumeClaim{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backupPVCName(backup.Name), Namespace: namespace}, pvc)).To(Succeed())

		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: namespace}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].VolumeMounts[0].SubPath).To(Equal(backup.Name))

		updated := &dbaasv1.DatabaseBackup{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: namespace}, updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(backupPhasePending))

		// envtest has no kubelet to actually run the Job, so simulate its
		// completion by patching Status directly, as the real Job controller
		// would once the Pod exits 0.
		job.Status.Succeeded = 1
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

		_, err = reconcileBackup(backup.Name)
		Expect(err).NotTo(HaveOccurred())

		final := &dbaasv1.DatabaseBackup{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: namespace}, final)).To(Succeed())
		Expect(final.Status.Phase).To(Equal(backupPhaseCompleted))
		Expect(final.Status.Location).To(Equal("pvc://" + backupPVCName(backup.Name) + "/" + backup.Name + "/dump.pgdump"))
		Expect(final.Status.CompletionTime).NotTo(BeNil())

		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
		Expect(k8sClient.Delete(ctx, job)).To(Succeed())
		Expect(k8sClient.Delete(ctx, pvc)).To(Succeed())
	})

	It("fails immediately when the referenced DatabaseInstance does not exist", func() {
		backup := &dbaasv1.DatabaseBackup{
			ObjectMeta: metav1.ObjectMeta{Name: "backup-missing-instance", Namespace: namespace},
			Spec: dbaasv1.DatabaseBackupSpec{
				InstanceRef: "does-not-exist",
				Storage:     dbaasv1.BackupStorageSpec{Backend: dbaasv1.BackupStorageBackendPVC, PVC: &dbaasv1.PVCStorageSpec{Size: "1Gi"}},
			},
		}
		Expect(k8sClient.Create(ctx, backup)).To(Succeed())

		_, err := reconcileBackup(backup.Name)
		Expect(err).NotTo(HaveOccurred())

		updated := &dbaasv1.DatabaseBackup{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: namespace}, updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(backupPhaseFailed))
		Expect(updated.Status.Message).NotTo(BeEmpty())

		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
	})
})
