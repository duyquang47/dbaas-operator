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

// DatabaseRestoreSpec defines a request to load a DatabaseBackup's dump back
// into a DatabaseInstance. Restoring is destructive to the target database
// (existing objects with the same name are dropped/replaced) and must be
// triggered explicitly - it is never triggered automatically.
type DatabaseRestoreSpec struct {
	// InstanceRef is the name of the DatabaseInstance to restore into, in
	// the same namespace.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	InstanceRef string `json:"instanceRef"`

	// BackupRef is the name of the DatabaseBackup to restore from, in the
	// same namespace. The backup must be in the Completed phase.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	BackupRef string `json:"backupRef"`
}

// DatabaseRestoreStatus reflects the observed state of a DatabaseRestore.
type DatabaseRestoreStatus struct {
	// Phase is the lifecycle state of the restore.
	// +optional
	Phase string `json:"phase,omitempty"`

	// StartTime records when the restore Job was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime records when the restore Job succeeded.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// Message carries human-readable detail, especially on Failed.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=".spec.instanceRef"
// +kubebuilder:printcolumn:name="Backup",type=string,JSONPath=".spec.backupRef"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// DatabaseRestore is the Schema for the databaserestores API
type DatabaseRestore struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DatabaseRestore
	// +required
	Spec DatabaseRestoreSpec `json:"spec"`

	// status defines the observed state of DatabaseRestore
	// +optional
	Status DatabaseRestoreStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DatabaseRestoreList contains a list of DatabaseRestore
type DatabaseRestoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DatabaseRestore `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DatabaseRestore{}, &DatabaseRestoreList{})
		return nil
	})
}
