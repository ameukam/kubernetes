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

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/kubernetes/pkg/apis/compute"
)

func newMicroVM() *compute.MicroVM {
	return &compute.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Name: "vm1", Namespace: "default", ResourceVersion: "1"},
		Spec: compute.MicroVMSpec{
			Resources:  compute.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
			BootSource: compute.MicroVMBootSource{Snapshot: &compute.MicroVMSnapshotSource{Name: "golden"}},
		},
	}
}

func TestPrepareForCreateDropsStatus(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	vm := newMicroVM()
	vm.Status.Phase = compute.MicroVMRunning
	NewStrategy().PrepareForCreate(ctx, vm)
	if vm.Status.Phase != "" {
		t.Errorf("status phase survived create: %q", vm.Status.Phase)
	}
	if vm.Generation != 1 {
		t.Errorf("generation = %d, want 1", vm.Generation)
	}
}

func TestPrepareForUpdate(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	strategy := NewStrategy()

	old := newMicroVM()
	old.Generation = 1
	old.Status.Phase = compute.MicroVMRunning

	// A user update cannot change status; only spec changes bump the generation.
	unchanged := old.DeepCopy()
	unchanged.Status.Phase = compute.MicroVMFailed
	unchanged.Labels = map[string]string{"a": "b"}
	strategy.PrepareForUpdate(ctx, unchanged, old)
	if unchanged.Status.Phase != compute.MicroVMRunning {
		t.Errorf("user update changed status phase to %q", unchanged.Status.Phase)
	}
	if unchanged.Generation != 1 {
		t.Errorf("metadata-only update bumped generation to %d", unchanged.Generation)
	}

	bound := old.DeepCopy()
	bound.Spec.NodeName = "node-1"
	strategy.PrepareForUpdate(ctx, bound, old)
	if bound.Generation != 2 {
		t.Errorf("spec update left generation at %d, want 2", bound.Generation)
	}
}

func TestStatusUpdateKeepsSpecAndMetadata(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	strategy := NewStatusStrategy(NewStrategy())

	old := newMicroVM()
	old.Spec.NodeName = "node-1"

	update := old.DeepCopy()
	update.Spec.NodeName = "node-2"
	update.Labels = map[string]string{"a": "b"}
	update.Status.Phase = compute.MicroVMRunning
	strategy.PrepareForUpdate(ctx, update, old)
	if update.Spec.NodeName != "node-1" {
		t.Errorf("status update changed spec.nodeName to %q", update.Spec.NodeName)
	}
	if len(update.Labels) != 0 {
		t.Errorf("status update changed labels: %v", update.Labels)
	}
	if update.Status.Phase != compute.MicroVMRunning {
		t.Errorf("status update dropped phase")
	}
}

func TestCheckGracefulDelete(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	strategy := NewStrategy()
	grace := func(i int64) *int64 { return &i }
	tests := map[string]struct {
		node      string
		phase     compute.MicroVMPhase
		requested *int64
		want      int64
	}{
		"bound, default":    {node: "node-1", want: DefaultDeletionGracePeriodSeconds},
		"bound, requested":  {node: "node-1", requested: grace(5), want: 5},
		"bound, forced":     {node: "node-1", requested: grace(0), want: 0},
		"bound, negative":   {node: "node-1", requested: grace(-3), want: 1},
		"unbound":           {requested: grace(60), want: 0},
		"bound but failed":  {node: "node-1", phase: compute.MicroVMFailed, want: 0},
		"bound and running": {node: "node-1", phase: compute.MicroVMRunning, want: DefaultDeletionGracePeriodSeconds},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			vm := newMicroVM()
			vm.Spec.NodeName = tc.node
			vm.Status.Phase = tc.phase
			options := &metav1.DeleteOptions{GracePeriodSeconds: tc.requested}
			if !strategy.CheckGracefulDelete(ctx, vm, options) {
				t.Fatal("CheckGracefulDelete returned false")
			}
			if *options.GracePeriodSeconds != tc.want {
				t.Errorf("grace period = %d, want %d", *options.GracePeriodSeconds, tc.want)
			}
		})
	}
}

func TestNodeNameTrigger(t *testing.T) {
	vm := newMicroVM()
	vm.Spec.NodeName = "node-1"
	trigger, ok := TriggerFunc[compute.MicroVMSelectorNodeName]
	if !ok {
		t.Fatalf("no trigger for %s", compute.MicroVMSelectorNodeName)
	}
	if got := trigger(vm); got != "node-1" {
		t.Errorf("trigger value = %q, want node-1", got)
	}
}

func TestNodeNameFieldSelector(t *testing.T) {
	vm := newMicroVM()
	vm.Spec.NodeName = "node-1"
	_, f, err := GetAttrs(vm)
	if err != nil {
		t.Fatal(err)
	}
	if !fields.OneTermEqualSelector(compute.MicroVMSelectorNodeName, "node-1").Matches(f) {
		t.Errorf("selector spec.nodeName=node-1 does not match %v", f)
	}
	if fields.OneTermEqualSelector(compute.MicroVMSelectorNodeName, "node-2").Matches(f) {
		t.Errorf("selector spec.nodeName=node-2 matches %v", f)
	}
	keys, err := NodeNameIndexFunc(vm)
	if err != nil || len(keys) != 1 || keys[0] != "node-1" {
		t.Errorf("index keys = %v, %v", keys, err)
	}
	if p := Match(labels.Everything(), fields.Everything()); len(p.IndexFields) != 1 || p.IndexFields[0] != compute.MicroVMSelectorNodeName {
		t.Errorf("index fields = %v", p.IndexFields)
	}
}
