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
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

const (
	phasePending      = "Pending"
	phaseProvisioning = "Provisioning"
	phaseInitializing = "Initializing"
	phaseRunning      = "Running"
	phaseFailed       = "Failed"

	defaultUsernameKey = "username"
	defaultPasswordKey = "password"

	// Default HA images. The public bitnami/* catalog was removed from Docker Hub
	// in 2025, so HA defaults point at the bitnamilegacy/* mirror with pinned tags.
	// Override spec.image to use a different version or registry.
	defaultPostgresHAImage = "bitnamilegacy/postgresql-repmgr:16.6.0-debian-12-r3"
	defaultMySQLHAImage    = "bitnamilegacy/mysql:8.0.40-debian-12-r5"
	defaultMongoDBHAImage  = "bitnamilegacy/mongodb:7.0.9-debian-12-r4"

	// haRunningRecheckInterval re-triggers HA reconciliation while Running so
	// the primary Service selector keeps tracking the real primary even when
	// a "soft" failover (old primary demoted but its pod still Ready)
	// produces no watched object event.
	haRunningRecheckInterval = 30 * time.Second
)

// imageFor returns the user-provided image override when set, otherwise the
// supplied default image reference.
func imageFor(dbi *dbaasv1.DatabaseInstance, defaultImage string) string {
	if dbi.Spec.Image != "" {
		return dbi.Spec.Image
	}
	return defaultImage
}

// haImageByVersion maps a friendly major version to a known-pullable
// bitnamilegacy tag per engine, so users only need to set spec.version (e.g.
// "16") in HA mode instead of a full image reference.
var haImageByVersion = map[dbaasv1.DatabaseEngine]map[string]string{
	dbaasv1.DatabaseEnginePostgres: {
		"13": "bitnamilegacy/postgresql-repmgr:13.9.0-debian-11-r32",
		"14": "bitnamilegacy/postgresql-repmgr:14.9.0-debian-11-r57",
		"15": "bitnamilegacy/postgresql-repmgr:15.9.0-debian-12-r0",
		"16": "bitnamilegacy/postgresql-repmgr:16.6.0-debian-12-r3",
		"17": "bitnamilegacy/postgresql-repmgr:17.6.0-debian-12-r2",
	},
	dbaasv1.DatabaseEngineMySQL: {
		"5.7": "bitnamilegacy/mysql:5.7.43-debian-11-r73",
		"8.0": "bitnamilegacy/mysql:8.0.40-debian-12-r5",
		"8.4": "bitnamilegacy/mysql:8.4.5-debian-12-r0",
	},
	dbaasv1.DatabaseEngineMongoDB: {
		"5.0": "bitnamilegacy/mongodb:5.0.24-debian-11-r20",
		"6.0": "bitnamilegacy/mongodb:6.0.9-debian-11-r16",
		"7.0": "bitnamilegacy/mongodb:7.0.15-debian-12-r2",
		"8.0": "bitnamilegacy/mongodb:8.0.13-debian-12-r0",
	},
}

// haImageDefaults is the fallback HA image per engine when spec.version is not a
// recognized major version and no spec.image override is provided.
var haImageDefaults = map[dbaasv1.DatabaseEngine]string{
	dbaasv1.DatabaseEnginePostgres: defaultPostgresHAImage,
	dbaasv1.DatabaseEngineMySQL:    defaultMySQLHAImage,
	dbaasv1.DatabaseEngineMongoDB:  defaultMongoDBHAImage,
}

// haImageFor resolves the HA container image for an engine. Precedence:
// explicit spec.image > major-version lookup > per-engine default.
func haImageFor(dbi *dbaasv1.DatabaseInstance, engine dbaasv1.DatabaseEngine) string {
	if dbi.Spec.Image != "" {
		return dbi.Spec.Image
	}
	if tag, ok := haImageByVersion[engine][dbi.Spec.Version]; ok {
		return tag
	}
	return haImageDefaults[engine]
}

// DatabaseInstanceReconciler reconciles a DatabaseInstance object.
type DatabaseInstanceReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// PrimaryChecker detects which HA pod is currently primary/master, used
	// to keep the primary Service selector correct across failovers. May be
	// nil (e.g. in unit tests that don't exercise HA), in which case primary
	// detection falls back to the last known primary / pod ordinal 0.
	PrimaryChecker PrimaryChecker
}

// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=dbaas.dbaas.io,resources=databaseinstances/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims;services;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete

// Reconcile moves the cluster toward the requested database topology.
func (r *DatabaseInstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	dbi := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, req.NamespacedName, dbi); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if err := r.validateReferencedSecrets(ctx, dbi); err != nil {
		log.Error(err, "Referenced Secret is not ready")
		if _, statusErr := r.updateStatus(ctx, dbi, phasePending, "", 0); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if dbi.Spec.Mode == dbaasv1.DatabaseModeHA {
		return r.reconcileHA(ctx, dbi)
	}

	switch dbi.Spec.Engine {
	case dbaasv1.DatabaseEnginePostgres:
		return r.reconcilePostgres(ctx, dbi)
	case dbaasv1.DatabaseEngineMySQL:
		return r.reconcileMySQL(ctx, dbi)
	case dbaasv1.DatabaseEngineMongoDB:
		return r.reconcileMongoDB(ctx, dbi)
	default:
		return r.updateStatus(ctx, dbi, phaseFailed, "", 0)
	}
}

func (r *DatabaseInstanceReconciler) reconcileHA(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	switch dbi.Spec.Engine {
	case dbaasv1.DatabaseEnginePostgres:
		return r.reconcilePostgresHA(ctx, dbi)
	case dbaasv1.DatabaseEngineMySQL:
		return r.reconcileMySQLHA(ctx, dbi)
	case dbaasv1.DatabaseEngineMongoDB:
		return r.reconcileMongoDBHA(ctx, dbi)
	default:
		return r.updateStatus(ctx, dbi, phaseFailed, "", 0)
	}
}

// Define struct engineConfig
type engineConfig struct {
	engine      dbaasv1.DatabaseEngine
	image       string
	port        int32
	env         []corev1.EnvVar
	initCommand string
}

// Reconcile methods for each db engine
// All of them call the common method reconcileDatabase with different engineConfig
func (r *DatabaseInstanceReconciler) reconcilePostgres(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	return r.reconcileDatabase(ctx, dbi, engineConfig{
		engine: dbaasv1.DatabaseEnginePostgres,
		image:  imageFor(dbi, fmt.Sprintf("postgres:%s", dbi.Spec.Version)),
		port:   5432,
		env: []corev1.EnvVar{
			{Name: "POSTGRES_USER", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
			{Name: "POSTGRES_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
			{Name: "PGDATA", Value: "/var/lib/postgresql/data/pgdata"},
		},
		initCommand: postgresInitCommand(),
	})
}

func (r *DatabaseInstanceReconciler) reconcileMySQL(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	return r.reconcileDatabase(ctx, dbi, engineConfig{
		engine: dbaasv1.DatabaseEngineMySQL,
		image:  imageFor(dbi, fmt.Sprintf("mysql:%s", dbi.Spec.Version)),
		port:   3306,
		env: []corev1.EnvVar{
			{Name: "MYSQL_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
		},
		initCommand: mysqlInitCommand(),
	})
}

func (r *DatabaseInstanceReconciler) reconcileMongoDB(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	return r.reconcileDatabase(ctx, dbi, engineConfig{
		engine: dbaasv1.DatabaseEngineMongoDB,
		image:  imageFor(dbi, fmt.Sprintf("mongo:%s", dbi.Spec.Version)),
		port:   27017,
		env: []corev1.EnvVar{
			{Name: "MONGO_INITDB_ROOT_USERNAME", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
			{Name: "MONGO_INITDB_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
		},
		initCommand: mongoInitCommand(),
	})
}

// Common reconciliation logic for all database engines
// Include reconcile methods for PVC, Service, StatefulSet, Init Job, check pod readiness and update status
func (r *DatabaseInstanceReconciler) reconcileDatabase(ctx context.Context, dbi *dbaasv1.DatabaseInstance, cfg engineConfig) (ctrl.Result, error) {
	endpoint := fmt.Sprintf("%s.%s.svc.cluster.local", dbi.Name, dbi.Namespace)

	// Reconcile PVC
	if err := r.reconcilePVC(ctx, dbi); err != nil {
		return ctrl.Result{}, err
	}
	// Reconcile Service
	if err := r.reconcileService(ctx, dbi, cfg.port); err != nil {
		return ctrl.Result{}, err
	}
	// Reconcile StatefulSet
	if err := r.reconcileStatefulSet(ctx, dbi, cfg); err != nil {
		return ctrl.Result{}, err
	}
	// Check database pod readiness
	ready, err := r.isDatabasePodReady(ctx, dbi)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		// Update status to Provisioning
		if _, err := r.updateStatus(ctx, dbi, phaseProvisioning, endpoint, cfg.port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	// Reconcile Init Job
	done, err := r.reconcileInitJob(ctx, dbi, cfg, endpoint)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !done {
		// Update status to Initializing
		if _, err := r.updateStatus(ctx, dbi, phaseInitializing, endpoint, cfg.port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}
	// Update status to Running
	return r.updateStatus(ctx, dbi, phaseRunning, endpoint, cfg.port)
}

func (r *DatabaseInstanceReconciler) reconcilePostgresHA(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	const port int32 = 5432

	replicas := desiredHAReplicas(dbi)
	if replicas < 3 {
		if _, err := r.updateStatus(ctx, dbi, phaseFailed, "", 0); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, fmt.Errorf("postgres ha requires at least 3 replicas")
	}

	endpoint := fmt.Sprintf("%s.%s.svc.cluster.local", dbi.Name, dbi.Namespace)
	if err := r.reconcileHAService(ctx, dbi, port, true, 0); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcilePostgresHAStatefulSet(ctx, dbi, replicas, port); err != nil {
		return ctrl.Result{}, err
	}

	ready, err := r.areDatabasePodsReady(ctx, dbi, replicas)
	if err != nil {
		return ctrl.Result{}, err
	}

	superuserPassword, err := r.fetchSecretValue(ctx, dbi.Namespace, dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))
	if err != nil {
		return ctrl.Result{}, err
	}
	primaryOrdinal := r.detectPrimaryOrdinal(ctx, dbi, dbaasv1.DatabaseEnginePostgres, "postgres", superuserPassword, port, replicas)
	if err := r.reconcileHAService(ctx, dbi, port, false, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.updatePrimaryPod(ctx, dbi, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}

	if !ready {
		if _, err := r.updateStatus(ctx, dbi, phaseProvisioning, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	done, err := r.reconcileInitJob(ctx, dbi, engineConfig{
		engine:      dbaasv1.DatabaseEnginePostgres,
		image:       haImageFor(dbi, dbaasv1.DatabaseEnginePostgres),
		port:        port,
		initCommand: postgresInitCommand(),
	}, endpoint)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !done {
		if _, err := r.updateStatus(ctx, dbi, phaseInitializing, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if _, err := r.updateStatus(ctx, dbi, phaseRunning, endpoint, port); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: haRunningRecheckInterval}, nil
}

func (r *DatabaseInstanceReconciler) reconcileMySQLHA(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	const port int32 = 3306

	replicas := desiredHAReplicas(dbi)
	if replicas < 3 {
		if _, err := r.updateStatus(ctx, dbi, phaseFailed, "", 0); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, fmt.Errorf("mysql ha requires at least 3 replicas")
	}

	endpoint := fmt.Sprintf("%s.%s.svc.cluster.local", dbi.Name, dbi.Namespace)
	if err := r.reconcileHAService(ctx, dbi, port, true, 0); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcileMySQLHAStatefulSet(ctx, dbi, replicas, port); err != nil {
		return ctrl.Result{}, err
	}

	ready, err := r.areDatabasePodsReady(ctx, dbi, replicas)
	if err != nil {
		return ctrl.Result{}, err
	}

	superuserPassword, err := r.fetchSecretValue(ctx, dbi.Namespace, dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))
	if err != nil {
		return ctrl.Result{}, err
	}
	primaryOrdinal := r.detectPrimaryOrdinal(ctx, dbi, dbaasv1.DatabaseEngineMySQL, "root", superuserPassword, port, replicas)
	if err := r.reconcileHAService(ctx, dbi, port, false, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.updatePrimaryPod(ctx, dbi, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}

	if !ready {
		if _, err := r.updateStatus(ctx, dbi, phaseProvisioning, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	done, err := r.reconcileInitJob(ctx, dbi, engineConfig{
		engine:      dbaasv1.DatabaseEngineMySQL,
		image:       haImageFor(dbi, dbaasv1.DatabaseEngineMySQL),
		port:        port,
		initCommand: mysqlInitCommand(),
	}, endpoint)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !done {
		if _, err := r.updateStatus(ctx, dbi, phaseInitializing, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if _, err := r.updateStatus(ctx, dbi, phaseRunning, endpoint, port); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: haRunningRecheckInterval}, nil
}

func (r *DatabaseInstanceReconciler) reconcileMongoDBHA(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (ctrl.Result, error) {
	const port int32 = 27017

	replicas := desiredHAReplicas(dbi)
	if replicas < 3 {
		if _, err := r.updateStatus(ctx, dbi, phaseFailed, "", 0); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, fmt.Errorf("mongodb ha requires at least 3 replicas")
	}

	endpoint := fmt.Sprintf("%s.%s.svc.cluster.local", dbi.Name, dbi.Namespace)
	if err := r.reconcileHAService(ctx, dbi, port, true, 0); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcileMongoDBHAStatefulSet(ctx, dbi, replicas, port); err != nil {
		return ctrl.Result{}, err
	}

	ready, err := r.areDatabasePodsReady(ctx, dbi, replicas)
	if err != nil {
		return ctrl.Result{}, err
	}

	superuserUsername, err := r.fetchSecretValue(ctx, dbi.Namespace, dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))
	if err != nil {
		return ctrl.Result{}, err
	}
	superuserPassword, err := r.fetchSecretValue(ctx, dbi.Namespace, dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))
	if err != nil {
		return ctrl.Result{}, err
	}
	primaryOrdinal := r.detectPrimaryOrdinal(ctx, dbi, dbaasv1.DatabaseEngineMongoDB, superuserUsername, superuserPassword, port, replicas)
	if err := r.reconcileHAService(ctx, dbi, port, false, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.updatePrimaryPod(ctx, dbi, primaryOrdinal); err != nil {
		return ctrl.Result{}, err
	}

	if !ready {
		if _, err := r.updateStatus(ctx, dbi, phaseProvisioning, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	done, err := r.reconcileInitJob(ctx, dbi, engineConfig{
		engine:      dbaasv1.DatabaseEngineMongoDB,
		image:       haImageFor(dbi, dbaasv1.DatabaseEngineMongoDB),
		port:        port,
		initCommand: mongoInitCommand(),
	}, endpoint)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !done {
		if _, err := r.updateStatus(ctx, dbi, phaseInitializing, endpoint, port); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if _, err := r.updateStatus(ctx, dbi, phaseRunning, endpoint, port); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: haRunningRecheckInterval}, nil
}

func (r *DatabaseInstanceReconciler) reconcilePVC(ctx context.Context, dbi *dbaasv1.DatabaseInstance) error {
	// Parse the storage size from the DatabaseInstance spec
	storage, err := resource.ParseQuantity(dbi.Spec.Storage.Size)
	if err != nil {
		return fmt.Errorf("parse storage size: %w", err)
	}

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	// All in one function CreateOrUpdate: PVC not found => create, PVC found => update if needed
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, pvc, func() error {
		// Assign labels, access modes, storage requests, and storage class to PVC spec
		pvc.Labels = labelsFor(dbi)
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		pvc.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceStorage: storage}
		if dbi.Spec.Storage.StorageClass != "" {
			pvc.Spec.StorageClassName = &dbi.Spec.Storage.StorageClass
		}
		// Set the DatabaseInstance as the owner of the PVC for garbage collection
		// Inject owner information in metadata of PVC, service, statefulset, job => When the DatabaseInstance is deleted, all of them will be deleted automatically
		return controllerutil.SetControllerReference(dbi, pvc, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcileService(ctx context.Context, dbi *dbaasv1.DatabaseInstance, port int32) error {
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, service, func() error {
		service.Labels = labelsFor(dbi)
		service.Spec.Type = corev1.ServiceTypeClusterIP
		service.Spec.Selector = labelsFor(dbi)
		service.Spec.Ports = []corev1.ServicePort{{
			Name:       "database",
			Port:       port,
			TargetPort: intstr.FromInt32(port),
			Protocol:   corev1.ProtocolTCP,
		}}
		return controllerutil.SetControllerReference(dbi, service, r.Scheme)
	})
	return err
}

// reconcileHAService reconciles either the headless discovery Service (all
// pods, used for replication) or the primary Service (routes client traffic
// to whichever pod ordinal is currently primary, per primaryOrdinal -
// ignored when headless is true).
func (r *DatabaseInstanceReconciler) reconcileHAService(ctx context.Context, dbi *dbaasv1.DatabaseInstance, port int32, headless bool, primaryOrdinal int32) error {
	name := dbi.Name
	if headless {
		name = haHeadlessServiceName(dbi)
	}

	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: dbi.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, service, func() error {
		service.Labels = labelsFor(dbi)
		service.Spec.Type = corev1.ServiceTypeClusterIP
		service.Spec.Selector = labelsFor(dbi)
		if headless {
			service.Spec.ClusterIP = corev1.ClusterIPNone
			service.Spec.PublishNotReadyAddresses = true
		} else {
			service.Spec.Selector["statefulset.kubernetes.io/pod-name"] = fmt.Sprintf("%s-%d", dbi.Name, primaryOrdinal)
		}
		service.Spec.Ports = []corev1.ServicePort{{
			Name:       "database",
			Port:       port,
			TargetPort: intstr.FromInt32(port),
			Protocol:   corev1.ProtocolTCP,
		}}
		return controllerutil.SetControllerReference(dbi, service, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcileStatefulSet(ctx context.Context, dbi *dbaasv1.DatabaseInstance, cfg engineConfig) error {
	cpu, err := resource.ParseQuantity(dbi.Spec.Resources.CPU)
	if err != nil {
		return fmt.Errorf("parse cpu: %w", err)
	}
	memory, err := resource.ParseQuantity(dbi.Spec.Resources.Memory)
	if err != nil {
		return fmt.Errorf("parse memory: %w", err)
	}

	replicas := int32(1)
	imagePullPolicy := corev1.PullIfNotPresent
	if dbi.Spec.ImagePullPolicy != "" {
		imagePullPolicy = corev1.PullPolicy(dbi.Spec.ImagePullPolicy)
	}

	statefulSet := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, statefulSet, func() error {
		statefulSet.Labels = labelsFor(dbi)
		statefulSet.Spec.ServiceName = dbi.Name
		statefulSet.Spec.Replicas = &replicas
		statefulSet.Spec.Selector = &metav1.LabelSelector{MatchLabels: labelsFor(dbi)}
		statefulSet.Spec.Template.ObjectMeta.Labels = labelsFor(dbi)
		statefulSet.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:            "database",
			Image:           cfg.image,
			ImagePullPolicy: imagePullPolicy,
			Ports:           []corev1.ContainerPort{{Name: "database", ContainerPort: cfg.port, Protocol: corev1.ProtocolTCP}},
			Env:             cfg.env,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
			},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: dataMountPath(cfg.engine)}},
		}}
		statefulSet.Spec.Template.Spec.Volumes = []corev1.Volume{{
			Name: "data",
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: dbi.Name},
			},
		}}
		return controllerutil.SetControllerReference(dbi, statefulSet, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcilePostgresHAStatefulSet(ctx context.Context, dbi *dbaasv1.DatabaseInstance, replicas int32, port int32) error {
	cpu, err := resource.ParseQuantity(dbi.Spec.Resources.CPU)
	if err != nil {
		return fmt.Errorf("parse cpu: %w", err)
	}
	memory, err := resource.ParseQuantity(dbi.Spec.Resources.Memory)
	if err != nil {
		return fmt.Errorf("parse memory: %w", err)
	}
	storage, err := resource.ParseQuantity(dbi.Spec.Storage.Size)
	if err != nil {
		return fmt.Errorf("parse storage size: %w", err)
	}

	imagePullPolicy := corev1.PullIfNotPresent
	if dbi.Spec.ImagePullPolicy != "" {
		imagePullPolicy = corev1.PullPolicy(dbi.Spec.ImagePullPolicy)
	}

	statefulSet := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, statefulSet, func() error {
		statefulSet.Labels = labelsFor(dbi)
		statefulSet.Spec.ServiceName = postgresHAHeadlessServiceName(dbi)
		statefulSet.Spec.Replicas = &replicas
		statefulSet.Spec.Selector = &metav1.LabelSelector{MatchLabels: labelsFor(dbi)}
		statefulSet.Spec.Template.ObjectMeta.Labels = labelsFor(dbi)
		statefulSet.Spec.Template.Spec.SecurityContext = bitnamiPodSecurityContext()
		statefulSet.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:            "database",
			Image:           haImageFor(dbi, dbaasv1.DatabaseEnginePostgres),
			ImagePullPolicy: imagePullPolicy,
			Ports:           []corev1.ContainerPort{{Name: "database", ContainerPort: port, Protocol: corev1.ProtocolTCP}},
			Env: []corev1.EnvVar{
				{Name: "MY_POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
				{Name: "POSTGRESQL_POSTGRES_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "POSTGRESQL_USERNAME", Value: dbi.Spec.Database.Owner.Username},
				{Name: "POSTGRESQL_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.Database.Owner.SecretRef, passwordKey(dbi.Spec.Database.Owner.SecretRef))},
				{Name: "POSTGRESQL_DATABASE", Value: dbi.Spec.Database.Name},
				{Name: "REPMGR_USERNAME", Value: "repmgr"},
				{Name: "REPMGR_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "REPMGR_PRIMARY_HOST", Value: postgresHAPodDNS(dbi, 0)},
				{Name: "REPMGR_PARTNER_NODES", Value: postgresHAPartnerNodes(dbi, replicas)},
				{Name: "REPMGR_NODE_NAME", Value: "$(MY_POD_NAME)"},
				{Name: "REPMGR_NODE_NETWORK_NAME", Value: fmt.Sprintf("$(MY_POD_NAME).%s.%s.svc.cluster.local", postgresHAHeadlessServiceName(dbi), dbi.Namespace)},
				{Name: "REPMGR_PORT_NUMBER", Value: fmt.Sprintf("%d", port)},
				{Name: "POSTGRESQL_PORT_NUMBER", Value: fmt.Sprintf("%d", port)},
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
			},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/bitnami/postgresql"}},
		}}
		statefulSet.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{{
			ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: labelsFor(dbi)},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: storage},
				},
			},
		}}
		if dbi.Spec.Storage.StorageClass != "" {
			statefulSet.Spec.VolumeClaimTemplates[0].Spec.StorageClassName = &dbi.Spec.Storage.StorageClass
		}
		return controllerutil.SetControllerReference(dbi, statefulSet, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcileMySQLHAStatefulSet(ctx context.Context, dbi *dbaasv1.DatabaseInstance, replicas int32, port int32) error {
	cpu, memory, storage, err := parseResourceQuantities(dbi)
	if err != nil {
		return err
	}

	imagePullPolicy := corev1.PullIfNotPresent
	if dbi.Spec.ImagePullPolicy != "" {
		imagePullPolicy = corev1.PullPolicy(dbi.Spec.ImagePullPolicy)
	}

	statefulSet := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, statefulSet, func() error {
		statefulSet.Labels = labelsFor(dbi)
		statefulSet.Spec.ServiceName = haHeadlessServiceName(dbi)
		statefulSet.Spec.Replicas = &replicas
		statefulSet.Spec.Selector = &metav1.LabelSelector{MatchLabels: labelsFor(dbi)}
		statefulSet.Spec.Template.ObjectMeta.Labels = labelsFor(dbi)
		statefulSet.Spec.Template.Spec.SecurityContext = bitnamiPodSecurityContext()
		statefulSet.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:            "database",
			Image:           haImageFor(dbi, dbaasv1.DatabaseEngineMySQL),
			ImagePullPolicy: imagePullPolicy,
			Command:         []string{"/bin/bash", "-ec", mysqlHAEntrypointCommand()},
			Ports:           []corev1.ContainerPort{{Name: "database", ContainerPort: port, Protocol: corev1.ProtocolTCP}},
			Env: []corev1.EnvVar{
				{Name: "MY_POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
				{Name: "MYSQL_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MYSQL_REPLICATION_USER", Value: "replicator"},
				{Name: "MYSQL_REPLICATION_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MYSQL_MASTER_HOST", Value: haPodDNS(dbi, 0)},
				{Name: "MYSQL_MASTER_PORT_NUMBER", Value: fmt.Sprintf("%d", port)},
				// Slave nodes authenticate to the master as root to configure replication.
				// MYSQL_MASTER_ROOT_PASSWORD has no default and is required, otherwise the
				// slave cannot start replication and is left with an empty root password.
				{Name: "MYSQL_MASTER_ROOT_USER", Value: "root"},
				{Name: "MYSQL_MASTER_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MYSQL_PORT_NUMBER", Value: fmt.Sprintf("%d", port)},
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
			},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/bitnami/mysql"}},
		}}
		statefulSet.Spec.VolumeClaimTemplates = volumeClaimTemplates(dbi, storage)
		return controllerutil.SetControllerReference(dbi, statefulSet, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcileMongoDBHAStatefulSet(ctx context.Context, dbi *dbaasv1.DatabaseInstance, replicas int32, port int32) error {
	cpu, memory, storage, err := parseResourceQuantities(dbi)
	if err != nil {
		return err
	}

	imagePullPolicy := corev1.PullIfNotPresent
	if dbi.Spec.ImagePullPolicy != "" {
		imagePullPolicy = corev1.PullPolicy(dbi.Spec.ImagePullPolicy)
	}

	statefulSet := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: dbi.Name, Namespace: dbi.Namespace}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, statefulSet, func() error {
		statefulSet.Labels = labelsFor(dbi)
		statefulSet.Spec.ServiceName = haHeadlessServiceName(dbi)
		statefulSet.Spec.Replicas = &replicas
		statefulSet.Spec.Selector = &metav1.LabelSelector{MatchLabels: labelsFor(dbi)}
		statefulSet.Spec.Template.ObjectMeta.Labels = labelsFor(dbi)
		statefulSet.Spec.Template.Spec.SecurityContext = bitnamiPodSecurityContext()
		statefulSet.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:            "database",
			Image:           haImageFor(dbi, dbaasv1.DatabaseEngineMongoDB),
			ImagePullPolicy: imagePullPolicy,
			Command:         []string{"/bin/bash", "-ec", mongoHAEntrypointCommand()},
			Ports:           []corev1.ContainerPort{{Name: "database", ContainerPort: port, Protocol: corev1.ProtocolTCP}},
			Env: []corev1.EnvVar{
				{Name: "MY_POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
				{Name: "MONGODB_ROOT_USER", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MONGODB_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MONGODB_REPLICA_SET_NAME", Value: "rs0"},
				{Name: "MONGODB_REPLICA_SET_KEY", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MONGODB_INITIAL_PRIMARY_HOST", Value: haPodDNS(dbi, 0)},
				{Name: "MONGODB_INITIAL_PRIMARY_ROOT_USER", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MONGODB_INITIAL_PRIMARY_ROOT_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
				{Name: "MONGODB_ADVERTISED_HOSTNAME", Value: fmt.Sprintf("$(MY_POD_NAME).%s.%s.svc.cluster.local", haHeadlessServiceName(dbi), dbi.Namespace)},
				{Name: "MONGODB_PORT_NUMBER", Value: fmt.Sprintf("%d", port)},
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: cpu, corev1.ResourceMemory: memory},
			},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/bitnami/mongodb"}},
		}}
		statefulSet.Spec.VolumeClaimTemplates = volumeClaimTemplates(dbi, storage)
		return controllerutil.SetControllerReference(dbi, statefulSet, r.Scheme)
	})
	return err
}

func (r *DatabaseInstanceReconciler) reconcileInitJob(ctx context.Context, dbi *dbaasv1.DatabaseInstance, cfg engineConfig, endpoint string) (bool, error) {
	jobName := fmt.Sprintf("%s-init", dbi.Name)
	job := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Name: jobName, Namespace: dbi.Namespace}, job)
	if err == nil {
		if job.Status.Succeeded > 0 {
			return true, nil
		}
		if job.Status.Failed > 0 {
			return false, r.updateStatusOnly(ctx, dbi, phaseFailed, endpoint, cfg.port)
		}
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, err
	}

	backoffLimit := int32(3)
	job = &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: dbi.Namespace, Labels: labelsFor(dbi)}}
	if err := controllerutil.SetControllerReference(dbi, job, r.Scheme); err != nil {
		return false, err
	}

	job.Spec.BackoffLimit = &backoffLimit
	job.Spec.Template.ObjectMeta.Labels = labelsFor(dbi)
	job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
	databaseHost := dbi.Name
	if dbi.Spec.Mode == dbaasv1.DatabaseModeHA {
		databaseHost = haPodDNS(dbi, 0)
	}

	job.Spec.Template.Spec.Containers = []corev1.Container{{
		Name:            "init-database",
		Image:           cfg.image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{"/bin/sh", "-ec", cfg.initCommand},
		Env: []corev1.EnvVar{
			{Name: "DATABASE_HOST", Value: databaseHost},
			{Name: "DATABASE_NAME", Value: dbi.Spec.Database.Name},
			{Name: "DATABASE_OWNER", Value: dbi.Spec.Database.Owner.Username},
			{Name: "DATABASE_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.Database.Owner.SecretRef, passwordKey(dbi.Spec.Database.Owner.SecretRef))},
			{Name: "SUPERUSER_USERNAME", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
			{Name: "SUPERUSER_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
		},
	}}

	return false, r.Create(ctx, job)
}

func (r *DatabaseInstanceReconciler) isDatabasePodReady(ctx context.Context, dbi *dbaasv1.DatabaseInstance) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(dbi.Namespace), client.MatchingLabels(labelsFor(dbi))); err != nil {
		return false, err
	}
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil {
			continue
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
	}
	return false, nil
}

func (r *DatabaseInstanceReconciler) areDatabasePodsReady(ctx context.Context, dbi *dbaasv1.DatabaseInstance, expected int32) (bool, error) {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(dbi.Namespace), client.MatchingLabels(labelsFor(dbi))); err != nil {
		return false, err
	}

	var ready int32
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil {
			continue
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				ready++
				break
			}
		}
	}
	return ready >= expected, nil
}

// Validate referenced secret is exist and contain requried keys
func (r *DatabaseInstanceReconciler) validateReferencedSecrets(ctx context.Context, dbi *dbaasv1.DatabaseInstance) error {
	refs := []struct {
		ref  dbaasv1.SecretReference
		keys []string
	}{
		{ref: dbi.Spec.SuperuserSecretRef, keys: []string{usernameKey(dbi.Spec.SuperuserSecretRef), passwordKey(dbi.Spec.SuperuserSecretRef)}},
		{ref: dbi.Spec.Database.Owner.SecretRef, keys: []string{passwordKey(dbi.Spec.Database.Owner.SecretRef)}},
	}
	for _, item := range refs {
		secret := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Name: item.ref.Name, Namespace: dbi.Namespace}, secret); err != nil {
			return err
		}
		for _, key := range item.keys {
			if _, ok := secret.Data[key]; !ok {
				return fmt.Errorf("secret %s missing key %s", item.ref.Name, key)
			}
		}
	}
	return nil
}

// Wrapper function of updateStatusOnly
func (r *DatabaseInstanceReconciler) updateStatus(ctx context.Context, dbi *dbaasv1.DatabaseInstance, phase, endpoint string, port int32) (ctrl.Result, error) {
	return ctrl.Result{}, r.updateStatusOnly(ctx, dbi, phase, endpoint, port)
}

func (r *DatabaseInstanceReconciler) updateStatusOnly(ctx context.Context, dbi *dbaasv1.DatabaseInstance, phase, endpoint string, port int32) error {
	latest := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, types.NamespacedName{Name: dbi.Name, Namespace: dbi.Namespace}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Status.Phase == phase && latest.Status.Endpoint == endpoint && latest.Status.Port == port {
		return nil
	}
	latest.Status.Phase = phase
	latest.Status.Endpoint = endpoint
	latest.Status.Port = port
	return r.Status().Update(ctx, latest)
}

// fetchSecretValue reads a single key out of a Secret referenced by name,
// used when the operator itself needs a credential value (e.g. to exec into
// a pod for primary detection) rather than injecting it via env var.
func (r *DatabaseInstanceReconciler) fetchSecretValue(ctx context.Context, namespace string, ref dbaasv1.SecretReference, key string) (string, error) {
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: namespace}, secret); err != nil {
		return "", err
	}
	value, ok := secret.Data[key]
	if !ok {
		return "", fmt.Errorf("secret %s missing key %s", ref.Name, key)
	}
	return string(value), nil
}

// updatePrimaryPod persists the currently detected primary pod name onto
// status, so a later reconcile can fall back to it if detection is
// inconclusive (e.g. mid-election).
func (r *DatabaseInstanceReconciler) updatePrimaryPod(ctx context.Context, dbi *dbaasv1.DatabaseInstance, primaryOrdinal int32) error {
	primaryPod := fmt.Sprintf("%s-%d", dbi.Name, primaryOrdinal)

	latest := &dbaasv1.DatabaseInstance{}
	if err := r.Get(ctx, types.NamespacedName{Name: dbi.Name, Namespace: dbi.Namespace}, latest); err != nil {
		return client.IgnoreNotFound(err)
	}
	if latest.Status.PrimaryPod == primaryPod {
		return nil
	}
	latest.Status.PrimaryPod = primaryPod
	return r.Status().Update(ctx, latest)
}

func labelsFor(dbi *dbaasv1.DatabaseInstance) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "databaseinstance",
		"app.kubernetes.io/instance":   dbi.Name,
		"app.kubernetes.io/managed-by": "dbaas-operator-ha",
	}
}

func desiredHAReplicas(dbi *dbaasv1.DatabaseInstance) int32 {
	if dbi.Spec.Replicas == nil {
		return 3
	}
	return *dbi.Spec.Replicas
}

func haHeadlessServiceName(dbi *dbaasv1.DatabaseInstance) string {
	return fmt.Sprintf("%s-headless", dbi.Name)
}

func haPodDNS(dbi *dbaasv1.DatabaseInstance, ordinal int32) string {
	return fmt.Sprintf("%s-%d.%s.%s.svc.cluster.local", dbi.Name, ordinal, haHeadlessServiceName(dbi), dbi.Namespace)
}

func haPartnerNodes(dbi *dbaasv1.DatabaseInstance, replicas int32) string {
	nodes := make([]string, 0, replicas)
	for i := int32(0); i < replicas; i++ {
		nodes = append(nodes, haPodDNS(dbi, i))
	}
	return strings.Join(nodes, ",")
}

func postgresHAHeadlessServiceName(dbi *dbaasv1.DatabaseInstance) string {
	return haHeadlessServiceName(dbi)
}

func postgresHAPodDNS(dbi *dbaasv1.DatabaseInstance, ordinal int32) string {
	return haPodDNS(dbi, ordinal)
}

func postgresHAPartnerNodes(dbi *dbaasv1.DatabaseInstance, replicas int32) string {
	return haPartnerNodes(dbi, replicas)
}

func parseResourceQuantities(dbi *dbaasv1.DatabaseInstance) (resource.Quantity, resource.Quantity, resource.Quantity, error) {
	cpu, err := resource.ParseQuantity(dbi.Spec.Resources.CPU)
	if err != nil {
		return resource.Quantity{}, resource.Quantity{}, resource.Quantity{}, fmt.Errorf("parse cpu: %w", err)
	}
	memory, err := resource.ParseQuantity(dbi.Spec.Resources.Memory)
	if err != nil {
		return resource.Quantity{}, resource.Quantity{}, resource.Quantity{}, fmt.Errorf("parse memory: %w", err)
	}
	storage, err := resource.ParseQuantity(dbi.Spec.Storage.Size)
	if err != nil {
		return resource.Quantity{}, resource.Quantity{}, resource.Quantity{}, fmt.Errorf("parse storage size: %w", err)
	}
	return cpu, memory, storage, nil
}

// bitnamiPodSecurityContext returns the pod security context required by the
// bitnami/bitnamilegacy HA images. Those containers run as non-root UID 1001
// but keep the primary group 0 (root): everything under /opt/bitnami is owned
// by 1001:root and group-writable, so RunAsGroup must NOT be forced to 1001 or
// the container fails with "Permission denied" under /opt/bitnami. fsGroup=1001
// is added as a supplemental group so the mounted PVC (/bitnami/*) is writable.
func bitnamiPodSecurityContext() *corev1.PodSecurityContext {
	uid := int64(1001)
	return &corev1.PodSecurityContext{
		RunAsUser:    &uid,
		FSGroup:      &uid,
		RunAsNonRoot: ptrBool(true),
	}
}

func ptrBool(b bool) *bool {
	return &b
}

func volumeClaimTemplates(dbi *dbaasv1.DatabaseInstance, storage resource.Quantity) []corev1.PersistentVolumeClaim {
	templates := []corev1.PersistentVolumeClaim{{
		ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: labelsFor(dbi)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: storage},
			},
		},
	}}
	if dbi.Spec.Storage.StorageClass != "" {
		templates[0].Spec.StorageClassName = &dbi.Spec.Storage.StorageClass
	}
	return templates
}

func mysqlHAEntrypointCommand() string {
	return strings.Join([]string{
		`ordinal="${MY_POD_NAME##*-}"`,
		`if [ "$ordinal" = "0" ]; then`,
		`  export MYSQL_REPLICATION_MODE=master`,
		`else`,
		`  export MYSQL_REPLICATION_MODE=slave`,
		`fi`,
		`exec /opt/bitnami/scripts/mysql/entrypoint.sh /opt/bitnami/scripts/mysql/run.sh`,
	}, "\n")
}

func mongoHAEntrypointCommand() string {
	return strings.Join([]string{
		`ordinal="${MY_POD_NAME##*-}"`,
		`if [ "$ordinal" = "0" ]; then`,
		`  export MONGODB_REPLICA_SET_MODE=primary`,
		`  # The MONGODB_INITIAL_PRIMARY_* vars are only valid on secondary/arbiter`,
		`  # nodes; bitnami refuses to start a primary node when they are set.`,
		`  unset MONGODB_INITIAL_PRIMARY_HOST MONGODB_INITIAL_PRIMARY_PORT_NUMBER MONGODB_INITIAL_PRIMARY_ROOT_USER MONGODB_INITIAL_PRIMARY_ROOT_PASSWORD`,
		`else`,
		`  export MONGODB_REPLICA_SET_MODE=secondary`,
		`  # Secondaries authenticate to the primary via MONGODB_INITIAL_PRIMARY_ROOT_*`,
		`  # and must NOT carry their own root credentials, or bitnami refuses to start.`,
		`  unset MONGODB_ROOT_USER MONGODB_ROOT_PASSWORD`,
		`fi`,
		`exec /opt/bitnami/scripts/mongodb/entrypoint.sh /opt/bitnami/scripts/mongodb/run.sh`,
	}, "\n")
}

func dataMountPath(engine dbaasv1.DatabaseEngine) string {
	switch engine {
	case dbaasv1.DatabaseEnginePostgres:
		return "/var/lib/postgresql/data"
	case dbaasv1.DatabaseEngineMySQL:
		return "/var/lib/mysql"
	case dbaasv1.DatabaseEngineMongoDB:
		return "/data/db"
	default:
		return "/data"
	}
}

// Helper function to create EnvVarSource from SecretReference and key
func secretKeyRef(ref dbaasv1.SecretReference, key string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{
		SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name},
			Key:                  key,
		},
	}
}

// Check if the usernameKey and passwordKey are set in the SecretReference, if not use default keys (define in const
func usernameKey(ref dbaasv1.SecretReference) string {
	if ref.UsernameKey == "" {
		return defaultUsernameKey
	}
	return ref.UsernameKey
}

func passwordKey(ref dbaasv1.SecretReference) string {
	if ref.PasswordKey == "" {
		return defaultPasswordKey
	}
	return ref.PasswordKey
}

// Init command function for each database engine, use shell script to create database, user and grant privileges if not exist
func postgresInitCommand() string {
	return strings.Join([]string{
		`valid='^[A-Za-z_][A-Za-z0-9_]*$'`,
		`echo "$DATABASE_NAME" | grep -Eq "$valid"`,
		`echo "$DATABASE_OWNER" | grep -Eq "$valid"`,
		`pass=$(printf "%s" "$DATABASE_PASSWORD" | sed "s/'/''/g")`,
		`export PGPASSWORD="$SUPERUSER_PASSWORD"`,
		`psql -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d postgres -tc "SELECT 1 FROM pg_database WHERE datname = '$DATABASE_NAME'" | grep -q 1 || psql -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d postgres -c "CREATE DATABASE \"$DATABASE_NAME\""`,
		`psql -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d postgres -c "DO \$\$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$DATABASE_OWNER') THEN CREATE USER \"$DATABASE_OWNER\" WITH PASSWORD '$pass'; ELSE ALTER USER \"$DATABASE_OWNER\" WITH PASSWORD '$pass'; END IF; END \$\$;"`,
		`psql -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d postgres -c "GRANT ALL PRIVILEGES ON DATABASE \"$DATABASE_NAME\" TO \"$DATABASE_OWNER\""`,
		`psql -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d postgres -c "ALTER DATABASE \"$DATABASE_NAME\" OWNER TO \"$DATABASE_OWNER\""`,
	}, "\n")
}

func mysqlInitCommand() string {
	return strings.Join([]string{
		`valid='^[A-Za-z_][A-Za-z0-9_]*$'`,
		`echo "$DATABASE_NAME" | grep -Eq "$valid"`,
		`echo "$DATABASE_OWNER" | grep -Eq "$valid"`,
		`pass=$(printf "%s" "$DATABASE_PASSWORD" | sed "s/'/''/g")`,
		"mysql -h \"$DATABASE_HOST\" -u \"$SUPERUSER_USERNAME\" -p\"$SUPERUSER_PASSWORD\" -e \"CREATE DATABASE IF NOT EXISTS \\`$DATABASE_NAME\\`; CREATE USER IF NOT EXISTS '$DATABASE_OWNER'@'%' IDENTIFIED BY '$pass'; ALTER USER '$DATABASE_OWNER'@'%' IDENTIFIED BY '$pass'; GRANT ALL PRIVILEGES ON \\`$DATABASE_NAME\\`.* TO '$DATABASE_OWNER'@'%'; FLUSH PRIVILEGES;\"",
	}, "\n")
}

func mongoInitCommand() string {
	return strings.Join([]string{
		`mongosh "mongodb://$SUPERUSER_USERNAME:$SUPERUSER_PASSWORD@$DATABASE_HOST:27017/admin" --eval '`,
		`const dbName = process.env.DATABASE_NAME;`,
		`const userName = process.env.DATABASE_OWNER;`,
		`const password = process.env.DATABASE_PASSWORD;`,
		`if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(dbName) || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(userName)) { throw new Error("invalid database or username"); }`,
		`const target = db.getSiblingDB(dbName);`,
		`const existing = target.getUser(userName);`,
		`if (existing) { target.updateUser(userName, { pwd: password, roles: [{ role: "readWrite", db: dbName }] }); }`,
		`else { target.createUser({ user: userName, pwd: password, roles: [{ role: "readWrite", db: dbName }] }); }`,
		`try { target.createCollection("__dbaas_operator_init"); } catch (e) {}`,
		`'`,
	}, "\n")
}

// SetupWithManager sets up the controller with the Manager.
func (r *DatabaseInstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbaasv1.DatabaseInstance{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Owns(&corev1.Service{}).
		Owns(&batchv1.Job{}).
		Named("databaseinstance").
		Complete(r)
}
