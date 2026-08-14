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

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// DatabaseEngine is the supported database engine.
// +kubebuilder:validation:Enum=postgres;mysql;mongodb
type DatabaseEngine string

const (
	DatabaseEnginePostgres DatabaseEngine = "postgres"
	DatabaseEngineMySQL    DatabaseEngine = "mysql"
	DatabaseEngineMongoDB  DatabaseEngine = "mongodb"
)

// DatabaseMode controls the topology created by the operator.
// +kubebuilder:validation:Enum=standalone;ha
type DatabaseMode string

const (
	DatabaseModeStandalone DatabaseMode = "standalone"
	DatabaseModeHA         DatabaseMode = "ha"
)

// ResourceSpec defines compute requests and limits for the database container.
type ResourceSpec struct {
	// CPU is the requested and limited CPU quantity.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	CPU string `json:"cpu"`

	// Memory is the requested and limited memory quantity.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Memory string `json:"memory"`
}

// StorageSpec defines the persistent storage for the database instance.
type StorageSpec struct {
	// Size is the PVC storage request.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Size string `json:"size"`

	// StorageClass is the optional StorageClass name used by the PVC.
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
}

// SecretReference points to a Secret containing credentials.
type SecretReference struct {
	// Name is the Secret name in the same namespace as the DatabaseInstance.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// UsernameKey is the key containing the username. Defaults to username.
	// +optional
	UsernameKey string `json:"usernameKey,omitempty"`

	// PasswordKey is the key containing the password. Defaults to password.
	// +optional
	PasswordKey string `json:"passwordKey,omitempty"`
}

// DatabaseOwnerSpec defines the application user that owns or can access the database.
type DatabaseOwnerSpec struct {
	// Username is the database username to create.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]*$`
	Username string `json:"username"`

	// SecretRef points to the Secret containing the owner's password.
	// +kubebuilder:validation:Required
	SecretRef SecretReference `json:"secretRef"`
}

// DatabaseSpec defines the database and owner user to initialize.
type DatabaseSpec struct {
	// Name is the database name to create.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]*$`
	Name string `json:"name"`

	// Owner is the database owner or application user.
	// +kubebuilder:validation:Required
	Owner DatabaseOwnerSpec `json:"owner"`
}

// information in spec field in manifest file
type DatabaseInstanceSpec struct {
	// Mode controls whether the operator creates a single-node database or an HA topology.
	// Defaults to standalone.
	// +kubebuilder:default:=standalone
	// +optional
	Mode DatabaseMode `json:"mode,omitempty"`

	// Engine is the database engine to run.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=postgres;mysql;mongodb
	Engine DatabaseEngine `json:"engine"`

	// Version is the database engine image tag.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Version string `json:"version"`

	// Replicas is the desired pod count for HA mode. Standalone mode always uses one replica.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// Resources defines CPU and memory for the database container.
	// +kubebuilder:validation:Required
	Resources ResourceSpec `json:"resources"`

	// Storage defines the persistent volume claim for the database.
	// +kubebuilder:validation:Required
	Storage StorageSpec `json:"storage"`

	// SuperuserSecretRef points to superuser credentials used by the database image and init job.
	// +kubebuilder:validation:Required
	SuperuserSecretRef SecretReference `json:"superuserSecretRef"`

	// Database defines the database and owner user to initialize.
	// +kubebuilder:validation:Required
	Database DatabaseSpec `json:"database"`

	// ImagePullPolicy controls image pulling for the database container.
	// +optional
	ImagePullPolicy string `json:"imagePullPolicy,omitempty"`

	// Image overrides the full container image reference (repository:tag) for the
	// database pods and the init job. When empty, the operator selects a default
	// image per engine and mode (official images for standalone, bitnamilegacy
	// images for HA).
	// +optional
	Image string `json:"image,omitempty"`
}

// information in status field in manifest file
type DatabaseInstanceStatus struct {
	// Phase is the high-level lifecycle state of the database instance.
	// +optional
	Phase string `json:"phase,omitempty"`

	// Endpoint is the stable in-cluster DNS name for clients.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Port is the database service port.
	// +optional
	Port int32 `json:"port,omitempty"`

	// PrimaryPod is the name of the pod currently serving as the writable
	// primary/master in HA mode. The primary Service selector tracks this
	// pod so client writes keep working across a failover.
	// +optional
	PrimaryPod string `json:"primaryPod,omitempty"`

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the DatabaseInstance resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// DatabaseInstance is the Schema for the databaseinstances API
type DatabaseInstance struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of DatabaseInstance
	// +required
	Spec DatabaseInstanceSpec `json:"spec"`

	// status defines the observed state of DatabaseInstance
	// +optional
	Status DatabaseInstanceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DatabaseInstanceList contains a list of DatabaseInstance
type DatabaseInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []DatabaseInstance `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &DatabaseInstance{}, &DatabaseInstanceList{})
		return nil
	})
}
