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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

// jobDirection is whether a transfer Job dumps data out of an instance
// (backup) or loads it back in (restore).
type jobDirection int

const (
	directionBackup jobDirection = iota
	directionRestore
)

const (
	backupMountPath  = "/work"
	backupVolumeName = "work"
	// s3ToolsImage runs the upload/download step for the s3 backend. It is
	// intentionally separate from the DB engine image so no engine image
	// needs to bundle an S3 client.
	s3ToolsImage = "amazon/aws-cli:2.31.13"
)

// dumpFileName returns the dump file name (with extension) for an engine.
func dumpFileName(engine dbaasv1.DatabaseEngine) string {
	switch engine {
	case dbaasv1.DatabaseEnginePostgres:
		return "dump.pgdump"
	case dbaasv1.DatabaseEngineMySQL:
		return "dump.sql.gz"
	case dbaasv1.DatabaseEngineMongoDB:
		return "dump.archive.gz"
	default:
		return "dump.bin"
	}
}

// dumpCommand and restoreCommand assume DATABASE_HOST, DATABASE_NAME,
// SUPERUSER_USERNAME and SUPERUSER_PASSWORD are set in the container
// environment (see dbCredentialEnv) - the same convention reconcileInitJob
// already uses, including relying on the superuser Secret's username field
// holding the engine's actual fixed account name in HA mode (e.g. "postgres"
// for Postgres HA, "root" for MySQL) - see the test-manifest-ha samples.
func dumpCommand(engine dbaasv1.DatabaseEngine, filePath string) string {
	switch engine {
	case dbaasv1.DatabaseEnginePostgres:
		return fmt.Sprintf(`PGPASSWORD="$SUPERUSER_PASSWORD" pg_dump -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -Fc "$DATABASE_NAME" -f %s`, filePath)
	case dbaasv1.DatabaseEngineMySQL:
		return fmt.Sprintf(`mysqldump -h "$DATABASE_HOST" -u "$SUPERUSER_USERNAME" -p"$SUPERUSER_PASSWORD" --single-transaction --routines --triggers "$DATABASE_NAME" | gzip > %s`, filePath)
	case dbaasv1.DatabaseEngineMongoDB:
		return fmt.Sprintf(`mongodump --uri="mongodb://$SUPERUSER_USERNAME:$SUPERUSER_PASSWORD@$DATABASE_HOST:27017/$DATABASE_NAME?authSource=admin" --archive=%s --gzip`, filePath)
	default:
		return ""
	}
}

func restoreCommand(engine dbaasv1.DatabaseEngine, filePath string) string {
	switch engine {
	case dbaasv1.DatabaseEnginePostgres:
		return fmt.Sprintf(`PGPASSWORD="$SUPERUSER_PASSWORD" pg_restore --clean --if-exists --no-owner -h "$DATABASE_HOST" -U "$SUPERUSER_USERNAME" -d "$DATABASE_NAME" %s`, filePath)
	case dbaasv1.DatabaseEngineMySQL:
		return fmt.Sprintf(`gunzip -c %s | mysql -h "$DATABASE_HOST" -u "$SUPERUSER_USERNAME" -p"$SUPERUSER_PASSWORD" "$DATABASE_NAME"`, filePath)
	case dbaasv1.DatabaseEngineMongoDB:
		return fmt.Sprintf(`mongorestore --uri="mongodb://$SUPERUSER_USERNAME:$SUPERUSER_PASSWORD@$DATABASE_HOST:27017/$DATABASE_NAME?authSource=admin" --archive=%s --gzip --drop`, filePath)
	default:
		return ""
	}
}

// dbCredentialEnv returns the env vars a dump/restore container needs to
// reach and authenticate against the target DatabaseInstance's primary
// Service (dbi.Name - dynamically correct in HA mode since Phase 1).
func dbCredentialEnv(dbi *dbaasv1.DatabaseInstance) []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "DATABASE_HOST", Value: dbi.Name},
		{Name: "DATABASE_NAME", Value: dbi.Spec.Database.Name},
		{Name: "SUPERUSER_USERNAME", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, usernameKey(dbi.Spec.SuperuserSecretRef))},
		{Name: "SUPERUSER_PASSWORD", ValueFrom: secretKeyRef(dbi.Spec.SuperuserSecretRef, passwordKey(dbi.Spec.SuperuserSecretRef))},
	}
}

// dumpToolsImage resolves the image used to run the dump/restore client
// tools: an explicit override, else the target instance's own resolved
// engine image, which already bundles matching-version client tools.
func dumpToolsImage(dbi *dbaasv1.DatabaseInstance, override string) string {
	if override != "" {
		return override
	}
	if dbi.Spec.Mode == dbaasv1.DatabaseModeHA {
		return haImageFor(dbi, dbi.Spec.Engine)
	}
	switch dbi.Spec.Engine {
	case dbaasv1.DatabaseEnginePostgres:
		return imageFor(dbi, fmt.Sprintf("postgres:%s", dbi.Spec.Version))
	case dbaasv1.DatabaseEngineMySQL:
		return imageFor(dbi, fmt.Sprintf("mysql:%s", dbi.Spec.Version))
	case dbaasv1.DatabaseEngineMongoDB:
		return imageFor(dbi, fmt.Sprintf("mongo:%s", dbi.Spec.Version))
	default:
		return ""
	}
}

// backupPVCName is the dedicated PVC name the operator creates for a
// DatabaseBackup when spec.storage.pvc.claimName is empty.
func backupPVCName(backupName string) string {
	return backupName + "-storage"
}

// s3ObjectKey is the bucket key a backup's dump is written to/read from,
// namespaced under the backup's own name so a shared bucket/prefix never
// collides between backups.
func s3ObjectKey(s3 *dbaasv1.S3StorageSpec, backupName, fileName string) string {
	prefix := ""
	if s3 != nil && s3.Prefix != "" {
		prefix = strings.TrimSuffix(s3.Prefix, "/") + "/"
	}
	return prefix + backupName + "/" + fileName
}

// backupLocation returns the human-readable status.Location for a completed
// backup.
func backupLocation(storage dbaasv1.BackupStorageSpec, backupName string, engine dbaasv1.DatabaseEngine) string {
	fileName := dumpFileName(engine)
	switch storage.Backend {
	case dbaasv1.BackupStorageBackendS3:
		bucket := ""
		if storage.S3 != nil {
			bucket = storage.S3.Bucket
		}
		return fmt.Sprintf("s3://%s/%s", bucket, s3ObjectKey(storage.S3, backupName, fileName))
	case dbaasv1.BackupStorageBackendPVC:
		claim := backupPVCName(backupName)
		if storage.PVC != nil && storage.PVC.ClaimName != "" {
			claim = storage.PVC.ClaimName
		}
		return fmt.Sprintf("pvc://%s/%s/%s", claim, backupName, fileName)
	default:
		return ""
	}
}

func s3ForcePathStyle(s3 *dbaasv1.S3StorageSpec) bool {
	if s3 == nil {
		return false
	}
	if s3.ForcePathStyle != nil {
		return *s3.ForcePathStyle
	}
	return s3.Endpoint != ""
}

func awsEndpointFlag(s3 *dbaasv1.S3StorageSpec) string {
	if s3 == nil || s3.Endpoint == "" {
		return ""
	}
	return " --endpoint-url " + shellQuote(s3.Endpoint)
}

func s3UploadCommand(s3 *dbaasv1.S3StorageSpec, localPath, s3URL string) string {
	prefix := ""
	if s3ForcePathStyle(s3) {
		prefix = "aws configure set default.s3.addressing_style path && "
	}
	return fmt.Sprintf(`%saws s3 cp %s %s%s`, prefix, shellQuote(localPath), shellQuote(s3URL), awsEndpointFlag(s3))
}

func s3DownloadCommand(s3 *dbaasv1.S3StorageSpec, s3URL, localPath string) string {
	prefix := ""
	if s3ForcePathStyle(s3) {
		prefix = "aws configure set default.s3.addressing_style path && "
	}
	return fmt.Sprintf(`%saws s3 cp %s %s%s`, prefix, shellQuote(s3URL), shellQuote(localPath), awsEndpointFlag(s3))
}

// s3AccessKeyIDKey and s3SecretAccessKeyKey default to different Secret key
// names than the database usernameKey/passwordKey helpers, since S3
// credentials are conventionally named accessKeyId/secretAccessKey.
func s3AccessKeyIDKey(ref dbaasv1.SecretReference) string {
	if ref.UsernameKey == "" {
		return "accessKeyId"
	}
	return ref.UsernameKey
}

func s3SecretAccessKeyKey(ref dbaasv1.SecretReference) string {
	if ref.PasswordKey == "" {
		return "secretAccessKey"
	}
	return ref.PasswordKey
}

func s3Env(s3 *dbaasv1.S3StorageSpec) []corev1.EnvVar {
	if s3 == nil {
		return nil
	}
	env := []corev1.EnvVar{
		{Name: "AWS_ACCESS_KEY_ID", ValueFrom: secretKeyRef(s3.SecretRef, s3AccessKeyIDKey(s3.SecretRef))},
		{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: secretKeyRef(s3.SecretRef, s3SecretAccessKeyKey(s3.SecretRef))},
	}
	if s3.Region != "" {
		env = append(env, corev1.EnvVar{Name: "AWS_DEFAULT_REGION", Value: s3.Region})
	}
	return env
}

// buildTransferPodSpec assembles the Pod spec for a backup or restore Job.
// objectName namespaces the dump within shared storage (bucket/prefix or a
// shared PVC claim) - it is the owning DatabaseBackup's name in both
// directions, so a restore reads from exactly where its backup wrote to.
func buildTransferPodSpec(dbi *dbaasv1.DatabaseInstance, engine dbaasv1.DatabaseEngine, direction jobDirection, storage dbaasv1.BackupStorageSpec, objectName, toolsImage string) corev1.PodSpec {
	fileName := dumpFileName(engine)
	workFile := backupMountPath + "/" + fileName

	var dbCommand string
	if direction == directionBackup {
		dbCommand = dumpCommand(engine, workFile)
	} else {
		dbCommand = restoreCommand(engine, workFile)
	}
	dbContainer := corev1.Container{
		Name:            "database",
		Image:           toolsImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{"/bin/sh", "-ec", dbCommand},
		Env:             dbCredentialEnv(dbi),
		VolumeMounts:    []corev1.VolumeMount{{Name: backupVolumeName, MountPath: backupMountPath}},
	}

	var volumes []corev1.Volume
	var initContainers, containers []corev1.Container

	switch storage.Backend {
	case dbaasv1.BackupStorageBackendPVC:
		claimName := backupPVCName(objectName)
		if storage.PVC != nil && storage.PVC.ClaimName != "" {
			claimName = storage.PVC.ClaimName
		}
		// Namespace the dump under the backup's own name so a shared claim
		// never collides between backups.
		dbContainer.VolumeMounts[0].SubPath = objectName
		volumes = []corev1.Volume{{
			Name:         backupVolumeName,
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName}},
		}}
		containers = []corev1.Container{dbContainer}

	case dbaasv1.BackupStorageBackendS3:
		volumes = []corev1.Volume{{Name: backupVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		bucket := ""
		if storage.S3 != nil {
			bucket = storage.S3.Bucket
		}
		s3URL := fmt.Sprintf("s3://%s/%s", bucket, s3ObjectKey(storage.S3, objectName, fileName))
		transferContainer := corev1.Container{
			Name:            "transfer",
			Image:           s3ToolsImage,
			ImagePullPolicy: corev1.PullIfNotPresent,
			Env:             s3Env(storage.S3),
			VolumeMounts:    []corev1.VolumeMount{{Name: backupVolumeName, MountPath: backupMountPath}},
		}
		if direction == directionBackup {
			transferContainer.Command = []string{"/bin/sh", "-ec", s3UploadCommand(storage.S3, workFile, s3URL)}
			initContainers = []corev1.Container{dbContainer}
			containers = []corev1.Container{transferContainer}
		} else {
			transferContainer.Command = []string{"/bin/sh", "-ec", s3DownloadCommand(storage.S3, s3URL, workFile)}
			initContainers = []corev1.Container{transferContainer}
			containers = []corev1.Container{dbContainer}
		}
	}

	return corev1.PodSpec{
		RestartPolicy:  corev1.RestartPolicyOnFailure,
		InitContainers: initContainers,
		Containers:     containers,
		Volumes:        volumes,
	}
}
