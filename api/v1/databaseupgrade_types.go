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

// DatabaseUpgradeSpec defines a request to move a DatabaseInstance to a new
// engine version without losing data. The operator dumps the instance,
// wipes its storage, lets it reprovision empty at the target version, and
// restores the dump back in - the only mechanism that works uniformly
// across engines, since a PostgreSQL major-version binary refuses to start
// against an older-major data directory.
type DatabaseUpgradeSpec struct {
	// InstanceRef is the name of the DatabaseInstance to upgrade, in the
	// same namespace.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	InstanceRef string `json:"instanceRef"`

	// TargetVersion is the spec.version to move the instance to.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	TargetVersion string `json:"targetVersion"`

	// TargetImage optionally overrides spec.image on the instance for the
	// upgrade, same semantics as DatabaseInstanceSpec.Image.
	// +optional
	TargetImage string `json:"targetImage,omitempty"`

	// BackupStorage defines where the safety dump taken before the upgrade
	// is stored. It is kept independently of this DatabaseUpgrade object so
	// it survives even if this object is later deleted.
	// +kubebuilder:validation:Required
	BackupStorage BackupStorageSpec `json:"backupStorage"`
}

// DatabaseUpgradeStatus reflects the observed state of a DatabaseUpgrade.
type DatabaseUpgradeStatus struct {
	// Phase is the current step of the upgrade state machine: Pending,
	// BackingUp, Wiping, Reprovisioning, Restoring, Completed, RolledBack,
	// or Failed. A rollback re-enters Wiping/Reprovisioning/Restoring with
	// RollingBack set to true rather than using a distinct phase value.
	// +optional
	Phase string `json:"phase,omitempty"`

	// PreviousVersion is the instance's spec.version before the upgrade
	// started, recorded for rollback.
	// +optional
	PreviousVersion string `json:"previousVersion,omitempty"`

	// PreviousImage is the instance's spec.image before the upgrade
	// started, recorded for rollback.
	// +optional
	PreviousImage string `json:"previousImage,omitempty"`

	// BackupRef is the name of the safety DatabaseBackup created for this
	// upgrade.
	// +optional
	BackupRef string `json:"backupRef,omitempty"`

	// RollingBack is true once the upgrade has switched to unwinding back
	// to PreviousVersion/PreviousImage after a failure. The Wiping,
	// Reprovisioning and Restoring phases are re-entered with this flag set
	// to drive them toward the previous version instead of the target.
	// +optional
	RollingBack bool `json:"rollingBack,omitempty"`

	// Attempts counts reprovisioning polls in the current phase, used to
	// bound how long the operator waits before treating a stuck
	// reprovision/restore as a failure requiring rollback.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`

	// Message carries human-readable detail, especially on Failed.
	// +optional
	Message string `json:"message,omitempty"`

	// StartTime records when the upgrade began.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime records when the upgrade reached a terminal phase.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=".spec.instanceRef"
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=".spec.targetVersion"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// DatabaseUpgrade is the Schema for the databaseupgrades API
type DatabaseUpgrade struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DatabaseUpgrade
	// +required
	Spec DatabaseUpgradeSpec `json:"spec"`

	// status defines the observed state of DatabaseUpgrade
	// +optional
	Status DatabaseUpgradeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DatabaseUpgradeList contains a list of DatabaseUpgrade
type DatabaseUpgradeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DatabaseUpgrade `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DatabaseUpgrade{}, &DatabaseUpgradeList{})
		return nil
	})
}
