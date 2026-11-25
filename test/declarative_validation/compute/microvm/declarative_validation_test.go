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

package microvm

import (
	"fmt"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	apitesting "k8s.io/kubernetes/pkg/api/testing"
	"k8s.io/kubernetes/pkg/apis/compute"
	registry "k8s.io/kubernetes/pkg/registry/compute/microvm"
	"k8s.io/kubernetes/test/declarative_validation/meta"

	// Ensure all API groups are registered with the scheme
	_ "k8s.io/kubernetes/pkg/apis/compute/install"
)

func TestDeclarativeValidate(t *testing.T) {
	for _, apiVersion := range apiVersions {
		t.Run(apiVersion, func(t *testing.T) {
			testDeclarativeValidate(t, apiVersion)
		})
	}
}

func testDeclarativeValidate(t *testing.T, apiVersion string) {
	testCases := map[string]struct {
		input  *compute.MicroVM
		errors field.ErrorList
	}{
		"valid snapshot": {
			input: mkMicroVM(),
		},
		"valid kernel": {
			input: mkMicroVM(setKernel("vmlinux-6.12", "rootfs", "quiet")),
		},
		"valid with node": {
			input: mkMicroVM(setNode("node-1")),
		},
		"invalid node name": {
			input: mkMicroVM(setNode("Node_1")),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "nodeName"), "", "").WithOrigin("format=k8s-long-name"),
			},
		},
		"vcpus missing": {
			input: mkMicroVM(setVCPUs(0)),
			errors: field.ErrorList{
				field.Required(field.NewPath("spec", "resources", "vcpuCount"), ""),
			},
		},
		"vcpus negative": {
			input: mkMicroVM(setVCPUs(-1)),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "resources", "vcpuCount"), "", "").WithOrigin("minimum"),
			},
		},
		"vcpus too many": {
			input: mkMicroVM(setVCPUs(257)),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "resources", "vcpuCount"), "", "").WithOrigin("maximum"),
			},
		},
		"no boot source": {
			input: mkMicroVM(func(vm *compute.MicroVM) { vm.Spec.BootSource = compute.MicroVMBootSource{} }),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "bootSource"), "", "").WithOrigin("union"),
			},
		},
		"two boot sources": {
			input: mkMicroVM(func(vm *compute.MicroVM) {
				vm.Spec.BootSource.Kernel = &compute.MicroVMKernelSource{Kernel: "k", RootDisk: "r"}
			}),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "bootSource"), "", "").WithOrigin("union"),
			},
		},
		"snapshot name missing": {
			input: mkMicroVM(setSnapshot("")),
			errors: field.ErrorList{
				field.Required(field.NewPath("spec", "bootSource", "snapshot", "name"), ""),
			},
		},
		"snapshot name invalid": {
			input: mkMicroVM(setSnapshot("Golden_1")),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "bootSource", "snapshot", "name"), "", "").WithOrigin("format=k8s-long-name"),
			},
		},
		"kernel and root disk missing": {
			input: mkMicroVM(setKernel("", "", "")),
			errors: field.ErrorList{
				field.Required(field.NewPath("spec", "bootSource", "kernel", "kernel"), ""),
				field.Required(field.NewPath("spec", "bootSource", "kernel", "rootDisk"), ""),
			},
		},
		"kernel and root disk invalid": {
			input: mkMicroVM(setKernel("Kernel!", "Root!", "")),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "bootSource", "kernel", "kernel"), "", "").WithOrigin("format=k8s-long-name"),
				field.Invalid(field.NewPath("spec", "bootSource", "kernel", "rootDisk"), "", "").WithOrigin("format=k8s-long-name"),
			},
		},
		"command line too long": {
			input: mkMicroVM(setKernel("k", "r", strings.Repeat("a", 4097))),
			errors: field.ErrorList{
				field.TooLong(field.NewPath("spec", "bootSource", "kernel", "commandLine"), "", 4096).WithOrigin("maxLength"),
			},
		},
	}
	ctx := genericapirequest.WithRequestInfo(genericapirequest.NewDefaultContext(), &genericapirequest.RequestInfo{
		APIGroup:          "compute.k8s.io",
		APIVersion:        apiVersion,
		Resource:          "microvms",
		IsResourceRequest: true,
		Verb:              "create",
	})
	strategy := registry.NewStrategy()
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			apitesting.VerifyValidationEquivalence(t, ctx, tc.input, strategy, tc.errors)
		})
	}
	meta.RunObjectMetaTestCases(t, ctx, mkMicroVM(), strategy, meta.WithStringentFinalizerValidation())
}

func TestDeclarativeValidateUpdate(t *testing.T) {
	for _, apiVersion := range apiVersions {
		t.Run(apiVersion, func(t *testing.T) {
			testDeclarativeValidateUpdate(t, apiVersion)
		})
	}
}

func testDeclarativeValidateUpdate(t *testing.T, apiVersion string) {
	testCases := map[string]struct {
		oldInput *compute.MicroVM
		input    *compute.MicroVM
		errors   field.ErrorList
	}{
		"no change": {
			oldInput: mkMicroVM(),
			input:    mkMicroVM(),
		},
		"bind to a node": {
			oldInput: mkMicroVM(),
			input:    mkMicroVM(setNode("node-1")),
		},
		"move to another node": {
			oldInput: mkMicroVM(setNode("node-1")),
			input:    mkMicroVM(setNode("node-2")),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "nodeName"), "", "").WithOrigin("update"),
			},
		},
		"unbind from its node": {
			oldInput: mkMicroVM(setNode("node-1")),
			input:    mkMicroVM(),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "nodeName"), "", "").WithOrigin("update"),
			},
		},
		"resize": {
			oldInput: mkMicroVM(),
			input:    mkMicroVM(setVCPUs(2)),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "resources"), "", "").WithOrigin("immutable"),
			},
		},
		"change boot source": {
			oldInput: mkMicroVM(),
			input:    mkMicroVM(setSnapshot("other")),
			errors: field.ErrorList{
				field.Invalid(field.NewPath("spec", "bootSource"), "", "").WithOrigin("immutable"),
			},
		},
	}
	ctx := genericapirequest.WithRequestInfo(genericapirequest.NewDefaultContext(), &genericapirequest.RequestInfo{
		APIGroup:          "compute.k8s.io",
		APIVersion:        apiVersion,
		Resource:          "microvms",
		IsResourceRequest: true,
		Verb:              "update",
	})
	strategy := registry.NewStrategy()
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			tc.oldInput.ResourceVersion = "0"
			tc.input.ResourceVersion = "1"
			apitesting.VerifyUpdateValidationEquivalence(t, ctx, tc.input, tc.oldInput, strategy, tc.errors)
		})
	}
	meta.RunObjectMetaUpdateTestCases(t, ctx, mkMicroVM(), strategy, meta.WithStringentFinalizerValidation())
}

func TestDeclarativeValidateStatusUpdate(t *testing.T) {
	for _, apiVersion := range apiVersions {
		t.Run(apiVersion, func(t *testing.T) {
			testDeclarativeValidateStatusUpdate(t, apiVersion)
		})
	}
}

func testDeclarativeValidateStatusUpdate(t *testing.T, apiVersion string) {
	testCases := map[string]struct {
		input  compute.MicroVMStatus
		errors field.ErrorList
	}{
		"running": {
			input: compute.MicroVMStatus{Phase: compute.MicroVMRunning, ObservedGeneration: new(int64(1))},
		},
		"unknown phase": {
			input: compute.MicroVMStatus{Phase: "Hibernating"},
			errors: field.ErrorList{
				field.NotSupported[string](field.NewPath("status", "phase"), "", nil),
			},
		},
		"too many conditions": {
			input: compute.MicroVMStatus{Conditions: mkConditions(33)},
			errors: field.ErrorList{
				field.TooMany(field.NewPath("status", "conditions"), 33, 32).WithOrigin("maxItems"),
			},
		},
		"dual-stack addresses": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "10.244.0.7"}, {IP: "fd00::7"}}},
		},
		"too many addresses": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "10.244.0.7"}, {IP: "fd00::7"}, {IP: "10.244.0.8"}}},
			errors: field.ErrorList{
				field.TooMany(field.NewPath("status", "addresses"), 3, 2).WithOrigin("maxItems"),
				field.Invalid(field.NewPath("status", "addresses").Index(2).Child("ip"), "", "").MarkFromImperative(),
			},
		},
		"address missing ip": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{}}},
			errors: field.ErrorList{
				field.Required(field.NewPath("status", "addresses").Index(0).Child("ip"), ""),
			},
		},
		"address not an ip": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "vm1.local"}}},
			errors: field.ErrorList{
				field.Invalid(field.NewPath("status", "addresses").Index(0).Child("ip"), "", "").WithOrigin("format=ip-strict").MarkFromImperative(),
			},
		},
		"two addresses of one family": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "10.244.0.7"}, {IP: "10.244.0.8"}}},
			errors: field.ErrorList{
				field.Invalid(field.NewPath("status", "addresses").Index(1).Child("ip"), "", "").MarkFromImperative(),
			},
		},
		"link-local address": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "169.254.10.2"}}},
			errors: field.ErrorList{
				field.Invalid(field.NewPath("status", "addresses").Index(0).Child("ip"), "", "").WithOrigin("format=endpoint-ip").MarkFromImperative(),
			},
		},
		"loopback address": {
			input: compute.MicroVMStatus{Addresses: []compute.MicroVMAddress{{IP: "::1"}}},
			errors: field.ErrorList{
				field.Invalid(field.NewPath("status", "addresses").Index(0).Child("ip"), "", "").WithOrigin("format=endpoint-ip").MarkFromImperative(),
			},
		},
		"observed generation zero": {
			input: compute.MicroVMStatus{ObservedGeneration: new(int64(0))},
			errors: field.ErrorList{
				field.Invalid(field.NewPath("status", "observedGeneration"), "", "").WithOrigin("minimum"),
			},
		},
	}
	ctx := genericapirequest.WithRequestInfo(genericapirequest.NewDefaultContext(), &genericapirequest.RequestInfo{
		APIGroup:          "compute.k8s.io",
		APIVersion:        apiVersion,
		Resource:          "microvms",
		IsResourceRequest: true,
		Verb:              "update",
		Subresource:       "status",
	})
	strategy := registry.NewStatusStrategy(registry.NewStrategy())
	for k, tc := range testCases {
		t.Run(k, func(t *testing.T) {
			oldVM := mkMicroVM(setNode("node-1"))
			oldVM.ResourceVersion = "0"
			vm := mkMicroVM(setNode("node-1"))
			vm.ResourceVersion = "1"
			vm.Status = tc.input
			apitesting.VerifyUpdateValidationEquivalence(t, ctx, vm, oldVM, strategy, tc.errors, apitesting.WithSubResources("status"))
		})
	}
	meta.RunConditionTestCases(t, ctx, field.NewPath("status", "conditions"), &compute.MicroVM{}, strategy, func(obj *compute.MicroVM, c []metav1.Condition) {
		*obj = *mkMicroVM(func(vm *compute.MicroVM) { vm.Status.Conditions = c })
	})
}

func mkConditions(n int) []metav1.Condition {
	conditions := make([]metav1.Condition, n)
	for i := range conditions {
		conditions[i] = metav1.Condition{
			Type:               fmt.Sprintf("Condition%d", i),
			Status:             metav1.ConditionTrue,
			Reason:             "Test",
			LastTransitionTime: metav1.Now(),
		}
	}
	return conditions
}

func mkMicroVM(tweaks ...func(*compute.MicroVM)) *compute.MicroVM {
	vm := &compute.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Name: "vm1", Namespace: "default"},
		Spec: compute.MicroVMSpec{
			Resources: compute.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
			BootSource: compute.MicroVMBootSource{
				Snapshot: &compute.MicroVMSnapshotSource{Name: "golden"},
			},
		},
	}
	for _, tweak := range tweaks {
		tweak(vm)
	}
	return vm
}

func setNode(name string) func(*compute.MicroVM) {
	return func(vm *compute.MicroVM) { vm.Spec.NodeName = name }
}

func setVCPUs(n int32) func(*compute.MicroVM) {
	return func(vm *compute.MicroVM) { vm.Spec.Resources.VCPUCount = n }
}

func setSnapshot(name string) func(*compute.MicroVM) {
	return func(vm *compute.MicroVM) {
		vm.Spec.BootSource = compute.MicroVMBootSource{Snapshot: &compute.MicroVMSnapshotSource{Name: name}}
	}
}

func setKernel(kernel, rootDisk, cmdline string) func(*compute.MicroVM) {
	return func(vm *compute.MicroVM) {
		vm.Spec.BootSource = compute.MicroVMBootSource{
			Kernel: &compute.MicroVMKernelSource{Kernel: kernel, RootDisk: rootDisk, CommandLine: cmdline},
		}
	}
}
