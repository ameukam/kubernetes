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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	apitesting "k8s.io/kubernetes/pkg/api/testing"
	"k8s.io/kubernetes/pkg/apis/compute"
	registry "k8s.io/kubernetes/pkg/registry/compute/microvm"
	"k8s.io/kubernetes/test/declarative_validation/meta"
)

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

