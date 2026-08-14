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
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

const (
	backupPhasePending   = "Pending"
	backupPhaseRunning   = "Running"
	backupPhaseCompleted = "Completed"
	backupPhaseFailed    = "Failed"

	defaultBackupPVCSize = "1Gi"
)

// DatabaseBackupReconciler reconciles a DatabaseBackup object.
type DatabaseBackupReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databasebackups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databasebackups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databasebackups/finalizers,verbs=update
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances,verbs=get;list;watch

// Reconcile drives a DatabaseBackup through Pending -> Running -> Completed/Failed.
func (r *DatabaseBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	backup := &dbaasv1.DatabaseBackup{}
	if err := r.Get(ctx, req.NamespacedName, backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if backup.Status.Phase == backupPhaseCompleted || backup.Status.Phase == backupPhaseFailed {
		return ctrl.Result{}, nil
	}

	dbi := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, types.NamespacedName{Name: backup.Spec.InstanceRef, Namespace: backup.Namespace}, dbi); err != nil {
		if apierrors.IsNotFound(err) {
			log.Error(err, "Referenced DatabaseInstance not found", "instanceRef", backup.Spec.InstanceRef)
			return ctrl.Result{}, r.updateBackupStatus(ctx, backup, backupPhaseFailed, "", fmt.Sprintf("DatabaseInstance %q not found", backup.Spec.InstanceRef))
		}
		return ctrl.Result{}, err
	}

	if backup.Spec.Storage.Backend == dbaasv1.BackupStorageBackendPVC &&
		(backup.Spec.Storage.PVC == nil || backup.Spec.Storage.PVC.ClaimName == "") {
		if err := r.reconcileBackupPVC(ctx, backup); err != nil {
			return ctrl.Result{}, err
		}
	}

	job := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: backup.Namespace}, job)
	if apierrors.IsNotFound(err) {
		if err := r.createBackupJob(ctx, backup, dbi); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.updateBackupStatus(ctx, backup, backupPhasePending, "", ""); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	switch {
	case job.Status.Succeeded > 0:
		location := backupLocation(backup.Spec.Storage, backup.Name, dbi.Spec.Engine)
		return ctrl.Result{}, r.updateBackupStatus(ctx, backup, backupPhaseCompleted, location, "")
	case job.Status.Failed > 0:
		return ctrl.Result{}, r.updateBackupStatus(ctx, backup, backupPhaseFailed, "", "backup Job failed, check Job/Pod logs for details")
	default:
		if err := r.updateBackupStatus(ctx, backup, backupPhaseRunning, "", ""); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
}

func (r *DatabaseBackupReconciler) createBackupJob(ctx context.Context, backup *dbaasv1.DatabaseBackup, dbi *dbaasv1.DatabaseInstance) error {
	toolsImage := dumpToolsImage(dbi, backup.Spec.ToolsImage)

	backoffLimit := int32(2)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: backup.Name, Namespace: backup.Namespace, Labels: backupLabels(backup)}}
	if err := controllerutil.SetControllerReference(backup, job, r.Scheme); err != nil {
		return err
	}
	job.Spec.BackoffLimit = &backoffLimit
	job.Spec.Template.ObjectMeta.Labels = backupLabels(backup)
	job.Spec.Template.Spec = buildTransferPodSpec(dbi, dbi.Spec.Engine, directionBackup, backup.Spec.Storage, backup.Name, toolsImage)
	return r.Create(ctx, job)
}

func (r *DatabaseBackupReconciler) reconcileBackupPVC(ctx context.Context, backup *dbaasv1.DatabaseBackup) error {
	size := defaultBackupPVCSize
	if backup.Spec.Storage.PVC != nil && backup.Spec.Storage.PVC.Size != "" {
		size = backup.Spec.Storage.PVC.Size
	}
	storage, err := resource.ParseQuantity(size)
	if err != nil {
		return fmt.Errorf("parse backup pvc size: %w", err)
	}

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: backupPVCName(backup.Name), Namespace: backup.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, pvc, func() error {
		pvc.Labels = backupLabels(backup)
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		pvc.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: storage}
		if backup.Spec.Storage.PVC != nil && backup.Spec.Storage.PVC.StorageClass != "" {
			pvc.Spec.StorageClassName = &backup.Spec.Storage.PVC.StorageClass
		}
		return controllerutil.SetControllerReference(backup, pvc, r.Scheme)
	})
	return err
}

func (r *DatabaseBackupReconciler) updateBackupStatus(ctx context.Context, backup *dbaasv1.DatabaseBackup, phase, location, message string) error {
	latest := &dbaasv1.DatabaseBackup{}
	if err := r.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: backup.Namespace}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Status.Phase == phase && latest.Status.Location == location && latest.Status.Message == message {
		return nil
	}

	now := metav1.Now()
	if latest.Status.StartTime == nil {
		latest.Status.StartTime = &now
	}
	if phase == backupPhaseCompleted || phase == backupPhaseFailed {
		latest.Status.CompletionTime = &now
	}
	latest.Status.Phase = phase
	if location != "" {
		latest.Status.Location = location
	}
	latest.Status.Message = message
	return r.Status().Update(ctx, latest)
}

func backupLabels(backup *dbaasv1.DatabaseBackup) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "databasebackup",
		"app.kubernetes.io/instance":   backup.Name,
		"app.kubernetes.io/managed-by": "dbaas-operator-ha",
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *DatabaseBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbaasv1.DatabaseBackup{}).
		Owns(&batchv1.Job{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Named("databasebackup").
		Complete(r)
}
