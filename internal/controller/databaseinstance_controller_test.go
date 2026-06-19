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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

var _ = Describe("DatabaseInstance Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		databaseinstance := &dbaasv1.DatabaseInstance{}

		BeforeEach(func() {
			By("creating referenced Secrets")
			for _, secret := range []*corev1.Secret{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "superuser-secret", Namespace: resourceNamespace},
					StringData: map[string]string{"username": "postgres", "password": "super-secret"},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "demo-user-secret", Namespace: resourceNamespace},
					StringData: map[string]string{"password": "demo-secret"},
				},
			} {
				existing := &corev1.Secret{}
				err := k8sClient.Get(ctx, types.NamespacedName{Name: secret.Name, Namespace: secret.Namespace}, existing)
				if errors.IsNotFound(err) {
					Expect(k8sClient.Create(ctx, secret)).To(Succeed())
				} else {
					Expect(err).NotTo(HaveOccurred())
				}
			}

			By("creating the custom resource for the Kind DatabaseInstance")
			err := k8sClient.Get(ctx, typeNamespacedName, databaseinstance)
			if err != nil && errors.IsNotFound(err) {
				resource := &dbaasv1.DatabaseInstance{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: dbaasv1.DatabaseInstanceSpec{
						Engine:  dbaasv1.DatabaseEnginePostgres,
						Version: "16",
						Resources: dbaasv1.ResourceSpec{
							CPU:    "100m",
							Memory: "128Mi",
						},
						Storage: dbaasv1.StorageSpec{
							Size: "1Gi",
						},
						SuperuserSecretRef: dbaasv1.SecretReference{Name: "superuser-secret"},
						Database: dbaasv1.DatabaseSpec{
							Name: "demo_db",
							Owner: dbaasv1.DatabaseOwnerSpec{
								Username:  "demo_user",
								SecretRef: dbaasv1.SecretReference{Name: "demo-user-secret"},
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &dbaasv1.DatabaseInstance{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance DatabaseInstance")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			for _, name := range []string{"superuser-secret", "demo-user-secret"} {
				secret := &corev1.Secret{}
				err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: resourceNamespace}, secret)
				if err == nil {
					Expect(k8sClient.Delete(ctx, secret)).To(Succeed())
				} else {
					Expect(errors.IsNotFound(err)).To(BeTrue())
				}
			}
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &DatabaseInstanceReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})
	})
})
