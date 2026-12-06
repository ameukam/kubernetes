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

package validation

import (
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	apimachineryvalidation "k8s.io/apimachinery/pkg/api/validation"
	unversionedvalidation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/sets"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/kubernetes/pkg/apis/compute"
	apivalidation "k8s.io/kubernetes/pkg/apis/core/validation"
)

// minMicroVMMemory is the smallest guest that boots a minimal Linux kernel.
var minMicroVMMemory = resource.MustParse("32Mi")

// ValidateMicroVM validates a new MicroVM. The spec is covered by declarative validation
// (Validate_MicroVMSpec) except memory, which is a resource.Quantity.
func ValidateMicroVM(vm *compute.MicroVM) field.ErrorList {
	allErrs := apivalidation.ValidateObjectMeta(&vm.ObjectMeta, true, apimachineryvalidation.NameIsDNSSubdomain, field.NewPath("metadata"))
	allErrs = append(allErrs, validateMemory(vm.Spec.Resources.Memory, field.NewPath("spec", "resources", "memory"))...)
	return allErrs
}

// ValidateMicroVMUpdate validates an update to a MicroVM's metadata or spec.
func ValidateMicroVMUpdate(vm, oldVM *compute.MicroVM) field.ErrorList {
	allErrs := apivalidation.ValidateObjectMetaUpdate(&vm.ObjectMeta, &oldVM.ObjectMeta, field.NewPath("metadata"))
	// Spec immutability and nodeName set-once are covered by declarative validation.
	return allErrs
}

// ValidateMicroVMStatusUpdate validates an update to a MicroVM's status.
func ValidateMicroVMStatusUpdate(vm, oldVM *compute.MicroVM) field.ErrorList {
	allErrs := apivalidation.ValidateObjectMetaUpdate(&vm.ObjectMeta, &oldVM.ObjectMeta, field.NewPath("metadata"))
	// phase and observedGeneration are covered by declarative validation; conditions are
	// also checked here because the shared condition validation is handwritten.
	allErrs = append(allErrs, unversionedvalidation.ValidateConditions(vm.Status.Conditions, field.NewPath("status", "conditions"))...)
	allErrs = append(allErrs, validateAddresses(vm.Status.Addresses, field.NewPath("status", "addresses"))...)
	return allErrs
}

func validateMemory(q resource.Quantity, fldPath *field.Path) field.ErrorList {
	if q.Cmp(minMicroVMMemory) < 0 {
		return field.ErrorList{field.Invalid(fldPath, q.String(), "must be at least "+minMicroVMMemory.String())}
	}
	return nil
}

// validateAddresses allows at most one address per IP family; declarative validation caps the count.
func validateAddresses(addresses []compute.MicroVMAddress, fldPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList
	families := sets.New[bool]()
	for i, a := range addresses {
		idxPath := fldPath.Index(i).Child("ip")
		if a.IP == "" {
			continue // covered by declarative validation (required)
		}
		errs := utilvalidation.IsValidIP(idxPath, a.IP)
		if len(errs) > 0 {
			allErrs = append(allErrs, errs...)
			continue
		}
		// Endpoints are built from these addresses, so they follow the EndpointSlice rules.
		allErrs = append(allErrs, apivalidation.ValidateEndpointIP(a.IP, idxPath)...)
		isV4 := !strings.Contains(a.IP, ":")
		if families.Has(isV4) {
			allErrs = append(allErrs, field.Invalid(idxPath, a.IP, "at most one address per IP family"))
		}
		families.Insert(isV4)
	}
	return allErrs
}
