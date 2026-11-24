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
	"context"
	"fmt"

	"sigs.k8s.io/structured-merge-diff/v7/fieldpath"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	"k8s.io/kubernetes/pkg/apis/compute"
	"k8s.io/kubernetes/pkg/apis/compute/validation"
)

// microVMStrategy implements behavior for MicroVM objects.
type microVMStrategy struct {
	rest.DeclarativeValidation
	names.NameGenerator
}

// NewStrategy returns the strategy for MicroVM objects.
func NewStrategy() *microVMStrategy {
	return &microVMStrategy{
		rest.DeclarativeValidation{Scheme: legacyscheme.Scheme},
		names.SimpleNameGenerator,
	}
}

var _ = rest.ResetFieldsStrategy(&microVMStrategy{})
var _ = rest.RESTGracefulDeleteStrategy(&microVMStrategy{})

// DefaultDeletionGracePeriodSeconds is how long a bound MicroVM stays Terminating by
// default: its node stops the guest and then confirms by deleting the object.
const DefaultDeletionGracePeriodSeconds int64 = 30

func (*microVMStrategy) NamespaceScoped() bool {
	return true
}

// GetResetFields returns the fields the main resource does not let users write.
func (*microVMStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		"compute.k8s.io/v1alpha1": fieldpath.NewSet(
			fieldpath.MakePathOrDie("status"),
		),
	}
}

// PrepareForCreate drops status, which only the node reports.
func (*microVMStrategy) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	vm := obj.(*compute.MicroVM)
	vm.Status = compute.MicroVMStatus{}
	vm.Generation = 1
}

// PrepareForUpdate keeps status and bumps the generation on spec changes.
func (*microVMStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newVM := obj.(*compute.MicroVM)
	oldVM := old.(*compute.MicroVM)
	newVM.Status = oldVM.Status
	if !apiequality.Semantic.DeepEqual(oldVM.Spec, newVM.Spec) {
		newVM.Generation = oldVM.Generation + 1
	}
}

// CheckGracefulDelete keeps a MicroVM that is bound to a node until that node has stopped
// the guest and deletes the object itself, so a deleted object never hides a running guest.
// Unbound and Failed MicroVMs have no running guest and are deleted at once. A grace
// period of 0 forces immediate deletion, as for Pods.
func (*microVMStrategy) CheckGracefulDelete(ctx context.Context, obj runtime.Object, options *metav1.DeleteOptions) bool {
	if options == nil {
		return false
	}
	vm := obj.(*compute.MicroVM)
	period := DefaultDeletionGracePeriodSeconds
	if options.GracePeriodSeconds != nil {
		period = *options.GracePeriodSeconds
	}
	if vm.Spec.NodeName == "" || vm.Status.Phase == compute.MicroVMFailed {
		period = 0
	}
	if period < 0 {
		period = 1
	}
	options.GracePeriodSeconds = &period
	return true
}

func (*microVMStrategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	return validation.ValidateMicroVM(obj.(*compute.MicroVM))
}

func (*microVMStrategy) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string {
	return nil
}

func (*microVMStrategy) Canonicalize(obj runtime.Object) {}

func (*microVMStrategy) AllowCreateOnUpdate(ctx context.Context) bool {
	return false
}

func (*microVMStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return validation.ValidateMicroVMUpdate(obj.(*compute.MicroVM), old.(*compute.MicroVM))
}

func (*microVMStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

func (*microVMStrategy) AllowUnconditionalUpdate(ctx context.Context) bool {
	return false
}

// microVMStatusStrategy implements behavior for the status subresource.
type microVMStatusStrategy struct {
	*microVMStrategy
}

var _ = rest.ResetFieldsStrategy(&microVMStatusStrategy{})

// NewStatusStrategy returns the strategy for the status subresource.
func NewStatusStrategy(strategy *microVMStrategy) *microVMStatusStrategy {
	return &microVMStatusStrategy{strategy}
}

// GetResetFields returns the fields the status subresource does not let callers write.
func (*microVMStatusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		"compute.k8s.io/v1alpha1": fieldpath.NewSet(
			fieldpath.MakePathOrDie("spec"),
			fieldpath.MakePathOrDie("metadata"),
		),
	}
}

// PrepareForUpdate lets status writers change only status.
func (*microVMStatusStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newVM := obj.(*compute.MicroVM)
	oldVM := old.(*compute.MicroVM)
	metav1.ResetObjectMetaForStatus(&newVM.ObjectMeta, &oldVM.ObjectMeta)
	newVM.Spec = oldVM.Spec
}

func (*microVMStatusStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return validation.ValidateMicroVMStatusUpdate(obj.(*compute.MicroVM), old.(*compute.MicroVM))
}

func (*microVMStatusStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

// GetAttrs returns labels and fields of a MicroVM for filtering.
func GetAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	vm, ok := obj.(*compute.MicroVM)
	if !ok {
		return nil, nil, fmt.Errorf("not a MicroVM")
	}
	return labels.Set(vm.Labels), toSelectableFields(vm), nil
}

// Match returns a matcher that lets node agents list and watch only their own MicroVMs.
func Match(label labels.Selector, field fields.Selector) storage.SelectionPredicate {
	return storage.SelectionPredicate{
		Label:       label,
		Field:       field,
		GetAttrs:    GetAttrs,
		IndexFields: []string{compute.MicroVMSelectorNodeName},
	}
}

func toSelectableFields(vm *compute.MicroVM) fields.Set {
	f := make(fields.Set, 3)
	f[compute.MicroVMSelectorNodeName] = vm.Spec.NodeName
	return generic.AddObjectMetaFieldsSet(f, &vm.ObjectMeta, true)
}

// NodeNameTriggerFunc returns spec.nodeName so the watch cache delivers each event only
// to the watchers of that node instead of to every watcher.
func NodeNameTriggerFunc(obj runtime.Object) string {
	return obj.(*compute.MicroVM).Spec.NodeName
}

// TriggerFunc maps the spec.nodeName field selector to its trigger for the watch cache.
var TriggerFunc = map[string]storage.IndexerFunc{
	compute.MicroVMSelectorNodeName: NodeNameTriggerFunc,
}

// NodeNameIndexFunc returns the value of spec.nodeName for the watch cache index.
func NodeNameIndexFunc(obj interface{}) ([]string, error) {
	vm, ok := obj.(*compute.MicroVM)
	if !ok {
		return nil, fmt.Errorf("not a MicroVM")
	}
	return []string{vm.Spec.NodeName}, nil
}

// Indexers returns the watch cache indexers for MicroVMs.
func Indexers() *cache.Indexers {
	return &cache.Indexers{
		storage.FieldIndex(compute.MicroVMSelectorNodeName): NodeNameIndexFunc,
	}
}
