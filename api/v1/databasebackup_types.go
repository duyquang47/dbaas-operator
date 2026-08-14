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

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// BackupStorageBackend selects where a DatabaseBackup's dump is stored.
// +kubebuilder:validation:Enum=s3;pvc
type BackupStorageBackend string

const (
	BackupStorageBackendS3  BackupStorageBackend = "s3"
	BackupStorageBackendPVC BackupStorageBackend = "pvc"
)

// S3StorageSpec points at an S3-compatible bucket (AWS S3, MinIO, etc.).
type S3StorageSpec struct {
	// Endpoint is the S3-compatible endpoint URL. Leave empty to use AWS's
	// default endpoint for Region.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Region is the S3 region.
	// +optional
	Region string `json:"region,omitempty"`

	// Bucket is the target bucket name.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Bucket string `json:"bucket"`

	// Prefix is an optional key prefix under which dumps are stored.
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// ForcePathStyle forces path-style bucket addressing instead of
	// virtual-hosted style. Defaults to true when Endpoint is set (typical
	// for MinIO/self-hosted S3), false otherwise.
	// +optional
	ForcePathStyle *bool `json:"forcePathStyle,omitempty"`

	// SecretRef points to a Secret containing S3 credentials. UsernameKey
	// and PasswordKey (defaulting to "accessKeyId"/"secretAccessKey") select
	// the access key ID and secret access key.
	// +kubebuilder:validation:Required
	SecretRef SecretReference `json:"secretRef"`
}

// PVCStorageSpec stores the dump on a PersistentVolumeClaim inside the
// cluster.
type PVCStorageSpec struct {
	// ClaimName reuses an existing PVC. When empty, the operator creates a
	// dedicated PVC using Size and StorageClass.
	// +optional
	ClaimName string `json:"claimName,omitempty"`

	// Size is the PVC storage request, required when ClaimName is empty.
	// +optional
	Size string `json:"size,omitempty"`

	// StorageClass is the optional StorageClass name used when the operator
	// creates the PVC.
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
}

// BackupStorageSpec selects and configures the backup storage backend.
type BackupStorageSpec struct {
	// Backend selects where the dump is stored.
	// +kubebuilder:validation:Required
	Backend BackupStorageBackend `json:"backend"`

	// S3 configures the s3 backend. Required when Backend is "s3".
	// +optional
	S3 *S3StorageSpec `json:"s3,omitempty"`

	// PVC configures the pvc backend. Required when Backend is "pvc".
	// +optional
	PVC *PVCStorageSpec `json:"pvc,omitempty"`
}

// DatabaseBackupSpec defines a single on-demand backup of a DatabaseInstance.
type DatabaseBackupSpec struct {
	// InstanceRef is the name of the DatabaseInstance to back up, in the
	// same namespace.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	InstanceRef string `json:"instanceRef"`

	// ToolsImage overrides the image used to run the dump command (e.g.
	// pg_dump/mysqldump/mongodump). Defaults to the target instance's
	// resolved engine image, which already bundles the matching client
	// tools.
	// +optional
	ToolsImage string `json:"toolsImage,omitempty"`

	// Storage defines where the dump is written.
	// +kubebuilder:validation:Required
	Storage BackupStorageSpec `json:"storage"`
}

// DatabaseBackupStatus reflects the observed state of a DatabaseBackup.
type DatabaseBackupStatus struct {
	// Phase is the lifecycle state of the backup.
	// +optional
	Phase string `json:"phase,omitempty"`

	// StartTime records when the backup Job was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime records when the backup Job succeeded.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// Location is where the completed dump can be found, e.g.
	// "s3://bucket/prefix/name.dump" or "pvc://claimName/name.dump".
	// +optional
	Location string `json:"location,omitempty"`

	// Message carries human-readable detail, especially on Failed.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=".spec.instanceRef"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// DatabaseBackup is the Schema for the databasebackups API
type DatabaseBackup struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DatabaseBackup
	// +required
	Spec DatabaseBackupSpec `json:"spec"`

	// status defines the observed state of DatabaseBackup
	// +optional
	Status DatabaseBackupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DatabaseBackupList contains a list of DatabaseBackup
type DatabaseBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DatabaseBackup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DatabaseBackup{}, &DatabaseBackupList{})
		return nil
	})
}
