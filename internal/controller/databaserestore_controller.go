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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	restorePhasePending   = "Pending"
	restorePhaseRunning   = "Running"
	restorePhaseCompleted = "Completed"
	restorePhaseFailed    = "Failed"
)

// DatabaseRestoreReconciler reconciles a DatabaseRestore object.
type DatabaseRestoreReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaserestores,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaserestores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaserestores/finalizers,verbs=update
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databasebackups,verbs=get;list;watch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances,verbs=get;list;watch

// Reconcile drives a DatabaseRestore through Pending -> Running -> Completed/Failed.
func (r *DatabaseRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	restore := &dbaasv1.DatabaseRestore{}
	if err := r.Get(ctx, req.NamespacedName, restore); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if restore.Status.Phase == restorePhaseCompleted || restore.Status.Phase == restorePhaseFailed {
		return ctrl.Result{}, nil
	}

	dbi := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, types.NamespacedName{Name: restore.Spec.InstanceRef, Namespace: restore.Namespace}, dbi); err != nil {
		if apierrors.IsNotFound(err) {
			log.Error(err, "Referenced DatabaseInstance not found", "instanceRef", restore.Spec.InstanceRef)
			return ctrl.Result{}, r.updateRestoreStatus(ctx, restore, restorePhaseFailed, fmt.Sprintf("DatabaseInstance %q not found", restore.Spec.InstanceRef))
		}
		return ctrl.Result{}, err
	}

	backup := &dbaasv1.DatabaseBackup{}
	if err := r.Get(ctx, types.NamespacedName{Name: restore.Spec.BackupRef, Namespace: restore.Namespace}, backup); err != nil {
		if apierrors.IsNotFound(err) {
			log.Error(err, "Referenced DatabaseBackup not found", "backupRef", restore.Spec.BackupRef)
			return ctrl.Result{}, r.updateRestoreStatus(ctx, restore, restorePhaseFailed, fmt.Sprintf("DatabaseBackup %q not found", restore.Spec.BackupRef))
		}
		return ctrl.Result{}, err
	}
	if backup.Status.Phase != backupPhaseCompleted {
		if err := r.updateRestoreStatus(ctx, restore, restorePhasePending, fmt.Sprintf("waiting for DatabaseBackup %q to complete (phase=%s)", backup.Name, backup.Status.Phase)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	job := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: restore.Namespace}, job)
	if apierrors.IsNotFound(err) {
		if err := r.createRestoreJob(ctx, restore, backup, dbi); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.updateRestoreStatus(ctx, restore, restorePhasePending, ""); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	switch {
	case job.Status.Succeeded > 0:
		return ctrl.Result{}, r.updateRestoreStatus(ctx, restore, restorePhaseCompleted, "")
	case job.Status.Failed > 0:
		return ctrl.Result{}, r.updateRestoreStatus(ctx, restore, restorePhaseFailed, "restore Job failed, check Job/Pod logs for details")
	default:
		if err := r.updateRestoreStatus(ctx, restore, restorePhaseRunning, ""); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
}

func (r *DatabaseRestoreReconciler) createRestoreJob(ctx context.Context, restore *dbaasv1.DatabaseRestore, backup *dbaasv1.DatabaseBackup, dbi *dbaasv1.DatabaseInstance) error {
	toolsImage := dumpToolsImage(dbi, backup.Spec.ToolsImage)

	backoffLimit := int32(2)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: restore.Name, Namespace: restore.Namespace, Labels: restoreLabels(restore)}}
	if err := controllerutil.SetControllerReference(restore, job, r.Scheme); err != nil {
		return err
	}
	job.Spec.BackoffLimit = &backoffLimit
	job.Spec.Template.ObjectMeta.Labels = restoreLabels(restore)
	// objectName is the backup's own name, so the restore reads from
	// exactly where the backup wrote to (see buildTransferPodSpec).
	job.Spec.Template.Spec = buildTransferPodSpec(dbi, dbi.Spec.Engine, directionRestore, backup.Spec.Storage, backup.Name, toolsImage)
	return r.Create(ctx, job)
}

func (r *DatabaseRestoreReconciler) updateRestoreStatus(ctx context.Context, restore *dbaasv1.DatabaseRestore, phase, message string) error {
	latest := &dbaasv1.DatabaseRestore{}
	if err := r.Get(ctx, types.NamespacedName{Name: restore.Name, Namespace: restore.Namespace}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Status.Phase == phase && latest.Status.Message == message {
		return nil
	}

	now := metav1.Now()
	if latest.Status.StartTime == nil {
		latest.Status.StartTime = &now
	}
	if phase == restorePhaseCompleted || phase == restorePhaseFailed {
		latest.Status.CompletionTime = &now
	}
	latest.Status.Phase = phase
	latest.Status.Message = message
	return r.Status().Update(ctx, latest)
}

func restoreLabels(restore *dbaasv1.DatabaseRestore) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "databaserestore",
		"app.kubernetes.io/instance":   restore.Name,
		"app.kubernetes.io/managed-by": "dbaas-operator-ha",
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *DatabaseRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbaasv1.DatabaseRestore{}).
		Owns(&batchv1.Job{}).
		Named("databaserestore").
		Complete(r)
}
