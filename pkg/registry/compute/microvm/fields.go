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

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kubernetes/pkg/apis/compute"
)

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
