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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

var _ = Describe("DatabaseUpgrade Controller", func() {
	const (
		instanceName = "upgrade-test-instance"
		namespace    = "default"
	)
	ctx := context.Background()
	instanceKey := types.NamespacedName{Name: instanceName, Namespace: namespace}

	BeforeEach(func() {
		for _, secret := range []*corev1.Secret{
			{ObjectMeta: metav1.ObjectMeta{Name: "upgrade-superuser-secret", Namespace: namespace}, StringData: map[string]string{"username": "postgres", "password": "super-secret"}},
			{ObjectMeta: metav1.ObjectMeta{Name: "upgrade-demo-user-secret", Namespace: namespace}, StringData: map[string]string{"password": "demo-secret"}},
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
					SuperuserSecretRef: dbaasv1.SecretReference{Name: "upgrade-superuser-secret"},
					Database: dbaasv1.DatabaseSpec{
						Name:  "demo_db",
						Owner: dbaasv1.DatabaseOwnerSpec{Username: "demo_user", SecretRef: dbaasv1.SecretReference{Name: "upgrade-demo-user-secret"}},
					},
				},
			}
			Expect(k8sClient.Create(ctx, instance)).To(Succeed())
		}
	})

	reconcileUpgrade := func(name string) (reconcile.Result, error) {
		r := &DatabaseUpgradeReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		return r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: namespace}})
	}

	It("stays Pending while the target DatabaseInstance is not Running", func() {
		upgrade := &dbaasv1.DatabaseUpgrade{
			ObjectMeta: metav1.ObjectMeta{Name: "upgrade-not-ready", Namespace: namespace},
			Spec: dbaasv1.DatabaseUpgradeSpec{
				InstanceRef:   instanceName,
				TargetVersion: "17",
				BackupStorage: dbaasv1.BackupStorageSpec{Backend: dbaasv1.BackupStorageBackendPVC, PVC: &dbaasv1.PVCStorageSpec{Size: "1Gi"}},
			},
		}
		Expect(k8sClient.Create(ctx, upgrade)).To(Succeed())

		_, err := reconcileUpgrade(upgrade.Name)
		Expect(err).NotTo(HaveOccurred())

		updated := &dbaasv1.DatabaseUpgrade{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name, Namespace: namespace}, updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(upgradePhasePending))

		Expect(k8sClient.Delete(ctx, upgrade)).To(Succeed())
	})

	It("snapshots the previous version and creates a safety backup once the instance is Running", func() {
		instance := &dbaasv1.DatabaseInstance{}
		Expect(k8sClient.Get(ctx, instanceKey, instance)).To(Succeed())
		instance.Status.Phase = phaseRunning
		Expect(k8sClient.Status().Update(ctx, instance)).To(Succeed())

		upgrade := &dbaasv1.DatabaseUpgrade{
			ObjectMeta: metav1.ObjectMeta{Name: "upgrade-ready", Namespace: namespace},
			Spec: dbaasv1.DatabaseUpgradeSpec{
				InstanceRef:   instanceName,
				TargetVersion: "17",
				BackupStorage: dbaasv1.BackupStorageSpec{Backend: dbaasv1.BackupStorageBackendPVC, PVC: &dbaasv1.PVCStorageSpec{Size: "1Gi"}},
			},
		}
		Expect(k8sClient.Create(ctx, upgrade)).To(Succeed())

		_, err := reconcileUpgrade(upgrade.Name)
		Expect(err).NotTo(HaveOccurred())

		afterPending := &dbaasv1.DatabaseUpgrade{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name, Namespace: namespace}, afterPending)).To(Succeed())
		Expect(afterPending.Status.Phase).To(Equal(upgradePhaseBackingUp))
		Expect(afterPending.Status.PreviousVersion).To(Equal("16"))
		Expect(afterPending.Status.BackupRef).To(Equal(upgrade.Name + "-safety"))

		// Second reconcile enters handleBackingUp and creates the safety backup.
		_, err = reconcileUpgrade(upgrade.Name)
		Expect(err).NotTo(HaveOccurred())

		backup := &dbaasv1.DatabaseBackup{}
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: afterPending.Status.BackupRef, Namespace: namespace}, backup)).To(Succeed())
		Expect(backup.Spec.InstanceRef).To(Equal(instanceName))
		// The safety backup deliberately has no owner reference, so it
		// outlives this DatabaseUpgrade object.
		Expect(backup.OwnerReferences).To(BeEmpty())

		Expect(k8sClient.Delete(ctx, upgrade)).To(Succeed())
		Expect(k8sClient.Delete(ctx, backup)).To(Succeed())
	})
})
