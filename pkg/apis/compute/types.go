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

package compute

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MicroVM is a lightweight virtual machine that runs on a node without being a Pod.
type MicroVM struct {
	metav1.TypeMeta
	// +optional
	metav1.ObjectMeta

	Spec MicroVMSpec
	// +optional
	Status MicroVMStatus
}

// MicroVMSpec describes a microVM.
type MicroVMSpec struct {
	// +optional
	NodeName   string
	Resources  MicroVMResources
	BootSource MicroVMBootSource
}

// MicroVMResources are the resources given to a microVM guest.
type MicroVMResources struct {
	VCPUCount int32
	Memory    resource.Quantity
}

// MicroVMBootSource selects how a microVM guest starts. Exactly one member must be set.
type MicroVMBootSource struct {
	// +optional
	Snapshot *MicroVMSnapshotSource
	// +optional
	Kernel *MicroVMKernelSource
}

// MicroVMSnapshotSource restores a guest from a snapshot.
type MicroVMSnapshotSource struct {
	Name string
}

// MicroVMKernelSource boots a guest from a kernel and a root disk.
type MicroVMKernelSource struct {
	Kernel   string
	RootDisk string
	// +optional
	CommandLine string
}

// MicroVMSelectorNodeName is the field selector that node agents use to watch their own MicroVMs.
const MicroVMSelectorNodeName = "spec.nodeName"

// MicroVMPhase is a coarse summary of where a microVM is in its lifecycle.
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
// ready to receive traffic.
const MicroVMConditionReady = "Ready"

// MicroVMAddress is an IP address of a microVM guest.
type MicroVMAddress struct {
	IP string
}

// MicroVMStatus is the observed state of a microVM.
type MicroVMStatus struct {
	// +optional
	Phase MicroVMPhase
	// +optional
	Conditions []metav1.Condition
	// +optional
	ObservedGeneration *int64
	// +optional
	Addresses []MicroVMAddress
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// MicroVMList is a list of MicroVM objects.
type MicroVMList struct {
	metav1.TypeMeta
	// +optional
	metav1.ListMeta

	Items []MicroVM
}
