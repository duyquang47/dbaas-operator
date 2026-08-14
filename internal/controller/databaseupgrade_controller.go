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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
	upgradePhasePending        = "Pending"
	upgradePhaseBackingUp      = "BackingUp"
	upgradePhaseWiping         = "Wiping"
	upgradePhaseReprovisioning = "Reprovisioning"
	upgradePhaseRestoring      = "Restoring"
	upgradePhaseCompleted      = "Completed"
	// Note: there is no distinct "RollingBack" phase value - a rollback
	// re-enters Wiping/Reprovisioning/Restoring with status.RollingBack set
	// to true (see DatabaseUpgradeStatus.RollingBack), and status.Message
	// explains what's happening. This avoids duplicating the whole
	// sub-state machine for the rollback direction.
	upgradePhaseRolledBack = "RolledBack"
	upgradePhaseFailed     = "Failed"

	// maxReprovisionAttempts bounds how long the operator waits for the
	// instance to come back Running (forward or rollback direction) before
	// treating it as stuck. Polled every 10s, so ~10 minutes total.
	maxReprovisionAttempts = 60
)

// DatabaseUpgradeReconciler reconciles a DatabaseUpgrade object.
//
// It drives a DatabaseInstance through a safe version upgrade: dump the
// current data (via a DatabaseBackup), wipe the instance's storage, let the
// existing DatabaseInstanceReconciler reprovision it empty at the target
// version, then load the dump back in (via a DatabaseRestore). This is the
// only mechanism that works uniformly across engines, since a PostgreSQL
// major-version binary refuses to start against an older-major data
// directory - an in-place image swap would just crash-loop.
//
// On failure after the point of no return (Wiping onward), the same
// wipe/reprovision/restore cycle is re-run targeting PreviousVersion using
// the same safety backup, which is always valid for that rollback since it
// was dumped from exactly that version.
type DatabaseUpgradeReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseupgrades,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseupgrades/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseupgrades/finalizers,verbs=update
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databasebackups,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaserestores,verbs=get;list;watch;create

// Reconcile drives the DatabaseUpgrade state machine described on
// DatabaseUpgradeReconciler.
func (r *DatabaseUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	upgrade := &dbaasv1.DatabaseUpgrade{}
	if err := r.Get(ctx, req.NamespacedName, upgrade); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if isTerminalUpgradePhase(upgrade.Status.Phase) {
		return ctrl.Result{}, nil
	}

	dbi := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, types.NamespacedName{Name: upgrade.Spec.InstanceRef, Namespace: upgrade.Namespace}, dbi); err != nil {
		if apierrors.IsNotFound(err) {
			log.Error(err, "Referenced DatabaseInstance not found", "instanceRef", upgrade.Spec.InstanceRef)
			return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseFailed, fmt.Sprintf("DatabaseInstance %q not found", upgrade.Spec.InstanceRef))
		}
		return ctrl.Result{}, err
	}

	switch upgrade.Status.Phase {
	case "", upgradePhasePending:
		return r.handlePending(ctx, upgrade, dbi)
	case upgradePhaseBackingUp:
		return r.handleBackingUp(ctx, upgrade, dbi)
	case upgradePhaseWiping:
		return r.handleWiping(ctx, upgrade, dbi)
	case upgradePhaseReprovisioning:
		return r.handleReprovisioning(ctx, upgrade, dbi)
	case upgradePhaseRestoring:
		return r.handleRestoring(ctx, upgrade, dbi)
	default:
		return ctrl.Result{}, nil
	}
}

func (r *DatabaseUpgradeReconciler) handlePending(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	if dbi.Status.Phase != phaseRunning {
		if err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
			s.Phase = upgradePhasePending
			s.Message = fmt.Sprintf("waiting for DatabaseInstance %q to be Running", dbi.Name)
		}); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	var others dbaasv1.DatabaseUpgradeList
	if err := r.List(ctx, &others, client.InNamespace(upgrade.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	for _, other := range others.Items {
		if other.Name == upgrade.Name || other.Spec.InstanceRef != upgrade.Spec.InstanceRef {
			continue
		}
		if !isTerminalUpgradePhase(other.Status.Phase) {
			if err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
				s.Phase = upgradePhasePending
				s.Message = fmt.Sprintf("another upgrade %q is already in progress for this instance", other.Name)
			}); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
	}

	err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
		s.Phase = upgradePhaseBackingUp
		s.PreviousVersion = dbi.Spec.Version
		s.PreviousImage = dbi.Spec.Image
		s.BackupRef = upgrade.Name + "-safety"
		s.Message = ""
	})
	return ctrl.Result{Requeue: true}, err
}

func (r *DatabaseUpgradeReconciler) handleBackingUp(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	backup := &dbaasv1.DatabaseBackup{}
	err := r.Get(ctx, types.NamespacedName{Name: upgrade.Status.BackupRef, Namespace: upgrade.Namespace}, backup)
	if apierrors.IsNotFound(err) {
		// Deliberately no OwnerReference to upgrade: the safety backup must
		// outlive this DatabaseUpgrade object so a rollback dump is never
		// lost just because the upgrade record was cleaned up.
		backup = &dbaasv1.DatabaseBackup{
			ObjectMeta: metav1.ObjectMeta{Name: upgrade.Status.BackupRef, Namespace: upgrade.Namespace},
			Spec:       dbaasv1.DatabaseBackupSpec{InstanceRef: dbi.Name, Storage: upgrade.Spec.BackupStorage},
		}
		if err := r.Create(ctx, backup); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	switch backup.Status.Phase {
	case backupPhaseCompleted:
		err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) { s.Phase = upgradePhaseWiping })
		return ctrl.Result{Requeue: true}, err
	case backupPhaseFailed:
		return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseFailed, fmt.Sprintf("safety backup %q failed: %s", backup.Name, backup.Status.Message))
	default:
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
}

// handleWiping deletes the instance's StatefulSet and PVC(s) so it
// reprovisions from empty storage. Identical in both the forward and
// rollback direction - only the version reconcileReprovisioning patches in
// next differs.
func (r *DatabaseUpgradeReconciler) handleWiping(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Name: dbi.Name, Namespace: dbi.Namespace}, sts)
	if err == nil {
		if delErr := r.Delete(ctx, sts); delErr != nil && !apierrors.IsNotFound(delErr) {
			return ctrl.Result{}, delErr
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(dbi.Namespace), client.MatchingLabels(labelsFor(dbi))); err != nil {
		return ctrl.Result{}, err
	}
	if len(pods.Items) > 0 {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	pvcsRemaining := false
	for _, name := range instancePVCNames(dbi) {
		pvc := &corev1.PersistentVolumeClaim{}
		err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: dbi.Namespace}, pvc)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		pvcsRemaining = true
		if pvc.DeletionTimestamp == nil {
			if delErr := r.Delete(ctx, pvc); delErr != nil && !apierrors.IsNotFound(delErr) {
				return ctrl.Result{}, delErr
			}
		}
	}
	if pvcsRemaining {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	err = r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
		s.Phase = upgradePhaseReprovisioning
		s.Attempts = 0
	})
	return ctrl.Result{Requeue: true}, err
}

// instancePVCNames lists the PVC names created for dbi: the single static
// PVC in standalone mode, or one per-ordinal PVC (from the StatefulSet's
// volumeClaimTemplate named "data") in HA mode.
func instancePVCNames(dbi *dbaasv1.DatabaseInstance) []string {
	if dbi.Spec.Mode != dbaasv1.DatabaseModeHA {
		return []string{dbi.Name}
	}
	replicas := desiredHAReplicas(dbi)
	names := make([]string, 0, replicas)
	for i := int32(0); i < replicas; i++ {
		names = append(names, fmt.Sprintf("data-%s-%d", dbi.Name, i))
	}
	return names
}

func (r *DatabaseUpgradeReconciler) handleReprovisioning(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	targetVersion, targetImage := upgrade.Spec.TargetVersion, upgrade.Spec.TargetImage
	if upgrade.Status.RollingBack {
		targetVersion, targetImage = upgrade.Status.PreviousVersion, upgrade.Status.PreviousImage
	}

	if dbi.Spec.Version != targetVersion || dbi.Spec.Image != targetImage {
		latest := &dbaasv1.DatabaseInstance{}
		if err := r.Get(ctx, types.NamespacedName{Name: dbi.Name, Namespace: dbi.Namespace}, latest); err != nil {
			return ctrl.Result{}, err
		}
		latest.Spec.Version = targetVersion
		latest.Spec.Image = targetImage
		if err := r.Update(ctx, latest); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if dbi.Status.Phase != phaseRunning {
		if upgrade.Status.Attempts >= maxReprovisionAttempts {
			return r.handleReprovisionTimeout(ctx, upgrade)
		}
		if err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) { s.Attempts++ }); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
		s.Phase = upgradePhaseRestoring
		s.Attempts = 0
	})
	return ctrl.Result{Requeue: true}, err
}

func (r *DatabaseUpgradeReconciler) handleReprovisionTimeout(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade) (ctrl.Result, error) {
	if upgrade.Status.RollingBack {
		return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseFailed, fmt.Sprintf(
			"rollback to version %q did not become Running in time; safety backup %q still holds your pre-upgrade data - manual recovery required",
			upgrade.Status.PreviousVersion, upgrade.Status.BackupRef))
	}
	err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
		s.Phase = upgradePhaseWiping
		s.RollingBack = true
		s.Attempts = 0
		s.Message = fmt.Sprintf("target version %q did not become Running in time; rolling back to %q", upgrade.Spec.TargetVersion, upgrade.Status.PreviousVersion)
	})
	return ctrl.Result{Requeue: true}, err
}

func (r *DatabaseUpgradeReconciler) handleRestoring(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	restoreName := restoreObjectName(upgrade)
	restore := &dbaasv1.DatabaseRestore{}
	err := r.Get(ctx, types.NamespacedName{Name: restoreName, Namespace: upgrade.Namespace}, restore)
	if apierrors.IsNotFound(err) {
		restore = &dbaasv1.DatabaseRestore{
			ObjectMeta: metav1.ObjectMeta{Name: restoreName, Namespace: upgrade.Namespace},
			Spec:       dbaasv1.DatabaseRestoreSpec{InstanceRef: dbi.Name, BackupRef: upgrade.Status.BackupRef},
		}
		if err := controllerutil.SetControllerReference(upgrade, restore, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, restore); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	switch restore.Status.Phase {
	case restorePhaseCompleted:
		if upgrade.Status.RollingBack {
			return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseRolledBack, upgrade.Status.Message)
		}
		return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseCompleted, "")
	case restorePhaseFailed:
		if upgrade.Status.RollingBack {
			return ctrl.Result{}, r.finish(ctx, upgrade, upgradePhaseFailed, fmt.Sprintf(
				"rollback restore %q failed after the upgrade itself failed; safety backup %q must be restored manually",
				restore.Name, upgrade.Status.BackupRef))
		}
		err := r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
			s.Phase = upgradePhaseWiping
			s.RollingBack = true
			s.Attempts = 0
			s.Message = fmt.Sprintf("restore %q failed after the upgrade; rolling back to %q", restore.Name, upgrade.Status.PreviousVersion)
		})
		return ctrl.Result{Requeue: true}, err
	default:
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
}

// restoreObjectName returns a distinct DatabaseRestore name per direction,
// so a forward-attempt restore and a rollback-attempt restore never collide
// on the same object (they target different versions of the data).
func restoreObjectName(upgrade *dbaasv1.DatabaseUpgrade) string {
	if upgrade.Status.RollingBack {
		return upgrade.Name + "-rollback-restore"
	}
	return upgrade.Name + "-restore"
}

func isTerminalUpgradePhase(phase string) bool {
	return phase == upgradePhaseCompleted || phase == upgradePhaseRolledBack || phase == upgradePhaseFailed
}

func (r *DatabaseUpgradeReconciler) finish(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, phase, message string) error {
	return r.patchStatus(ctx, upgrade, func(s *dbaasv1.DatabaseUpgradeStatus) {
		s.Phase = phase
		if message != "" {
			s.Message = message
		}
		now := metav1.Now()
		s.CompletionTime = &now
	})
}

func (r *DatabaseUpgradeReconciler) patchStatus(ctx context.Context, upgrade *dbaasv1.DatabaseUpgrade, mutate func(*dbaasv1.DatabaseUpgradeStatus)) error {
	latest := &dbaasv1.DatabaseUpgrade{}
	if err := r.Get(ctx, types.NamespacedName{Name: upgrade.Name, Namespace: upgrade.Namespace}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Status.StartTime == nil {
		now := metav1.Now()
		latest.Status.StartTime = &now
	}
	mutate(&latest.Status)
	return r.Status().Update(ctx, latest)
}

// SetupWithManager sets up the controller with the Manager.
func (r *DatabaseUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbaasv1.DatabaseUpgrade{}).
		Owns(&dbaasv1.DatabaseRestore{}).
		Named("databaseupgrade").
		Complete(r)
}
