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

var _ = Describe("DatabaseRestore Controller", func() {
	const (
		instanceName = "restore-test-instance"
		namespace    = "default"
	)
	ctx := context.Background()
	instanceKey := types.NamespacedName{Name: instanceName, Namespace: namespace}

	BeforeEach(func() {
		for _, secret := range []*corev1.Secret{
			{ObjectMeta: metav1.ObjectMeta{Name: "restore-superuser-secret", Namespace: namespace}, StringData: map[string]string{"username": "postgres", "password": "super-secret"}},
			{ObjectMeta: metav1.ObjectMeta{Name: "restore-demo-user-secret", Namespace: namespace}, StringData: map[string]string{"password": "demo-secret"}},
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
					SuperuserSecretRef: dbaasv1.SecretReference{Name: "restore-superuser-secret"},
					Database: dbaasv1.DatabaseSpec{
						Name:  "demo_db",
						Owner: dbaasv1.DatabaseOwnerSpec{Username: "demo_user", SecretRef: dbaasv1.SecretReference{Name: "restore-demo-user-secret"}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
		}
	})

	reconcileRestore := func(name string) (reconcile.Result, error) {
		r := &DatabaseRestoreReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		return r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: namespace}})
	}

	It("waits without creating a Job while the referenced backup has not completed", func() {
		backup := &dbaasv1.DatabaseBackup{
			ObjectMeta: metav1.ObjectMeta{Name: "restore-src-backup-pending", Namespace: namespace},
			Spec: dbaasv1.DatabaseBackupSpec{
				InstanceRef: instanceName,
				Storage:     dbaasv1.BackupStorageSpec{Backend: dbaasv1.BackupStorageBackendPVC, PVC: &dbaasv1.PVCStorageSpec{Size: "1Gi"}},
			},
		}
		Expect(k8sClient.Create(ctx, backup)).To(Succeed())

		restore := &dbaasv1.DatabaseRestore{
			ObjectMeta: metav1.ObjectMeta{Name: "restore-waiting", Namespace: namespace},
			Spec:       dbaasv1.DatabaseRestoreSpec{InstanceRef: instanceName, BackupRef: backup.Name},
		}
		Expect(k8sClient.Create(ctx, restore)).To(Succeed())

		_, err := reconcileRestore(restore.Name)
		Expect(err).NotTo(HaveOccurred())

		job := &batchv1.Job{}
		err = k8sClient.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: namespace}, job)
		Expect(errors.IsNotFound(err)).To(BeTrue())

		updated := &dbaasv1.DatabaseRestore{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: namespace}, updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(restorePhasePending))

		Expect(k8sClient.Delete(ctx, restore)).To(Succeed())
		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
	})

	It("creates a restore Job once the referenced backup is Completed, and completes when the Job succeeds", func() {
		backup := &dbaasv1.DatabaseBackup{
			ObjectMeta: metav1.ObjectMeta{Name: "restore-src-backup-done", Namespace: namespace},
			Spec: dbaasv1.DatabaseBackupSpec{
				InstanceRef: instanceName,
				Storage:     dbaasv1.BackupStorageSpec{Backend: dbaasv1.BackupStorageBackendPVC, PVC: &dbaasv1.PVCStorageSpec{ClaimName: "pre-existing-claim"}},
			},
		}
		Expect(k8sClient.Create(ctx, backup)).To(Succeed())
		backup.Status.Phase = backupPhaseCompleted
		backup.Status.Location = "pvc://pre-existing-claim/" + backup.Name + "/dump.pgdump"
		Expect(k8sClient.Status().Update(ctx, backup)).To(Succeed())

		restore := &dbaasv1.DatabaseRestore{
			ObjectMeta: metav1.ObjectMeta{Name: "restore-ready", Namespace: namespace},
			Spec:       dbaasv1.DatabaseRestoreSpec{InstanceRef: instanceName, BackupRef: backup.Name},
		}
		Expect(k8sClient.Create(ctx, restore)).To(Succeed())

		_, err := reconcileRestore(restore.Name)
		Expect(err).NotTo(HaveOccurred())

		job := &batchv1.Job{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: namespace}, job)).To(Succeed())
		Expect(job.Spec.Template.Spec.Containers[0].VolumeMounts[0].SubPath).To(Equal(backup.Name))
		Expect(job.Spec.Template.Spec.Containers[0].VolumeMounts[0].Name).To(Equal(backupVolumeName))

		job.Status.Succeeded = 1
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

		_, err = reconcileRestore(restore.Name)
		Expect(err).NotTo(HaveOccurred())

		final := &dbaasv1.DatabaseRestore{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: namespace}, final)).To(Succeed())
		Expect(final.Status.Phase).To(Equal(restorePhaseCompleted))
		Expect(final.Status.CompletionTime).NotTo(BeNil())

		Expect(k8sClient.Delete(ctx, restore)).To(Succeed())
		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
		Expect(k8sClient.Delete(ctx, job)).To(Succeed())
	})
})
