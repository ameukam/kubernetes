/*
Copyright The Kubernetes Authors.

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

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:prerelease-lifecycle-gen:introduced=1.38
// +k8s:supportsSubresource="/status"

// MicroVM is a lightweight virtual machine that runs on a node without being a Pod.
// The node's microVM manager starts it through a node-local VMM driver; neither the
// container runtime interface (CRI) nor OCI images are involved.
// +k8s:validation-gen-nolint // Note: remove this when the API goes GA
type MicroVM struct {
	metav1.TypeMeta `json:",inline"`

	// Standard object's metadata.
	// More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	// spec describes the microVM.
	// +required
	Spec MicroVMSpec `json:"spec" protobuf:"bytes,2,opt,name=spec"`

	// status is the most recently observed state of the microVM, reported by the node.
	// +optional
	Status MicroVMStatus `json:"status,omitempty" protobuf:"bytes,3,opt,name=status"`
}

// MicroVMSpec describes a microVM.
type MicroVMSpec struct {
	// nodeName is the node that runs this microVM. It may be set at creation or later,
	// by a scheduler; once set it cannot be changed or cleared.
	// +optional
	// +k8s:optional
	// +k8s:format=k8s-long-name
	// +k8s:update=NoModify
	// +k8s:update=NoUnset
	NodeName string `json:"nodeName,omitempty" protobuf:"bytes,1,opt,name=nodeName"`

	// resources are the virtual CPUs and memory given to the guest.
	// They cannot be changed after creation.
	// +required
	// +k8s:immutable
	Resources MicroVMResources `json:"resources" protobuf:"bytes,2,opt,name=resources"`

	// bootSource selects how the guest starts. It cannot be changed after creation.
	// +required
	// +k8s:immutable
	BootSource MicroVMBootSource `json:"bootSource" protobuf:"bytes,3,opt,name=bootSource"`
}

// MicroVMResources are the resources given to a microVM guest.
type MicroVMResources struct {
	// vcpuCount is the number of virtual CPUs.
	// +required
	// +k8s:required
	// +k8s:minimum=1
	// +k8s:maximum=256
	VCPUCount int32 `json:"vcpuCount" protobuf:"varint,1,opt,name=vcpuCount"`

	// memory is the guest memory size. It must be at least 32Mi.
	// +required
	Memory resource.Quantity `json:"memory" protobuf:"bytes,2,opt,name=memory"`
}

// MicroVMBootSource selects how a microVM guest starts. Exactly one member must be set.
// Artifact names are resolved by the node's VMM driver; they are not OCI image references.
// +union
type MicroVMBootSource struct {
	// snapshot restores the guest from a snapshot known to the node's VMM driver.
	// +optional
	// +k8s:optional
	// +k8s:unionMember
	Snapshot *MicroVMSnapshotSource `json:"snapshot,omitempty" protobuf:"bytes,1,opt,name=snapshot"`

	// kernel boots the guest from a kernel and a root disk known to the node's VMM driver.
	// +optional
	// +k8s:optional
	// +k8s:unionMember
	Kernel *MicroVMKernelSource `json:"kernel,omitempty" protobuf:"bytes,2,opt,name=kernel"`
}

// MicroVMSnapshotSource restores a guest from a snapshot.
type MicroVMSnapshotSource struct {
	// name identifies the snapshot to the node's VMM driver.
	// +required
	// +k8s:required
	// +k8s:format=k8s-long-name
	Name string `json:"name" protobuf:"bytes,1,opt,name=name"`
}

// MicroVMKernelSource boots a guest from a kernel and a root disk.
type MicroVMKernelSource struct {
	// kernel identifies the guest kernel to the node's VMM driver.
	// +required
	// +k8s:required
	// +k8s:format=k8s-long-name
	Kernel string `json:"kernel" protobuf:"bytes,1,opt,name=kernel"`

	// rootDisk identifies the root disk image to the node's VMM driver.
	// +required
	// +k8s:required
	// +k8s:format=k8s-long-name
	RootDisk string `json:"rootDisk" protobuf:"bytes,2,opt,name=rootDisk"`

	// commandLine is appended to the guest kernel command line.
	// +optional
	// +k8s:optional
	// +k8s:maxLength=4096
	CommandLine string `json:"commandLine,omitempty" protobuf:"bytes,3,opt,name=commandLine"`
}

// MicroVMPhase is a coarse summary of where a microVM is in its lifecycle.
// +enum
// +k8s:enum
type MicroVMPhase string

const (
	// MicroVMPending means the microVM was accepted but is not running yet.
	MicroVMPending MicroVMPhase = "Pending"
	// MicroVMRunning means the guest is running.
	MicroVMRunning MicroVMPhase = "Running"
	// MicroVMFailed means the guest could not be started or stopped unexpectedly.
	MicroVMFailed MicroVMPhase = "Failed"
)

// MicroVMConditionReady is the condition type the node sets to True when the guest is
// ready to receive traffic. Endpoint controllers route only to Ready MicroVMs.
const MicroVMConditionReady = "Ready"

// MicroVMAddress is an IP address of a microVM guest.
type MicroVMAddress struct {
	// ip is an IPv4 or IPv6 address on the pod network.
	// +required
	// +k8s:required
	IP string `json:"ip" protobuf:"bytes,1,opt,name=ip"`
}

// MicroVMStatus is the observed state of a microVM.
type MicroVMStatus struct {
	// phase is a coarse summary of the microVM's state. Conditions carry the details.
	// +optional
	// +k8s:optional
	Phase MicroVMPhase `json:"phase,omitempty" protobuf:"bytes,1,opt,name=phase,casttype=MicroVMPhase"`

	// conditions describe the current state of the microVM.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	// +k8s:optional
	// +k8s:beta(since: "1.38")=+k8s:listType=map
	// +k8s:beta(since: "1.38")=+k8s:listMapKey=type
	// +k8s:maxItems=32
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type" protobuf:"bytes,2,rep,name=conditions"`

	// observedGeneration is the spec generation the node last acted on.
	// +optional
	// +k8s:optional
	// +k8s:minimum=1
	ObservedGeneration *int64 `json:"observedGeneration,omitempty" protobuf:"varint,3,opt,name=observedGeneration"`

	// addresses are the guest's IP addresses on the pod network, at most one per IP family.
	// +optional
	// +listType=atomic
	// +k8s:optional
	// +k8s:maxItems=2
	Addresses []MicroVMAddress `json:"addresses,omitempty" protobuf:"bytes,4,rep,name=addresses"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:prerelease-lifecycle-gen:introduced=1.38

// MicroVMList is a list of MicroVM objects.
type MicroVMList struct {
	metav1.TypeMeta `json:",inline"`

	// Standard list metadata.
	// +optional
	metav1.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	// items is the list of MicroVMs.
	Items []MicroVM `json:"items" protobuf:"bytes,2,rep,name=items"`
}
