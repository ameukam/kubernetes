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
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"


	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/ktesting"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

const testNode = "node-1"

func newVM(name string, vcpus int32) *computev1alpha1.MicroVM {
	return &computev1alpha1.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name), Generation: 1},
		Spec: computev1alpha1.MicroVMSpec{
			NodeName:   testNode,
			Resources:  computev1alpha1.MicroVMResources{VCPUCount: vcpus, Memory: resource.MustParse("256Mi")},
			BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
		},
	}
}

type harness struct {
	t      *testing.T
	ctx    context.Context
	client *fake.Clientset
	driver *microvmtesting.Driver
	mgr    *Manager
}

// start runs a manager against a fake API server and a fake driver. A nil driver
// leaves the manager waiting for one to register.
func start(t *testing.T, d *microvmtesting.Driver, cfg Config, objs ...*computev1alpha1.MicroVM) *harness {
	t.Helper()
	// Buffered, so that tests can check what was logged.
	logger := ktesting.NewLogger(t, ktesting.NewConfig(ktesting.BufferLogs(true)))
	ctx, cancel := context.WithCancel(klog.NewContext(context.Background(), logger))
	client := fake.NewClientset()
	// The fake API server sets no resource versions. Creates and updates from the
	// tests stand for other writers and get a new one, so the manager can tell them
	// from a cache that has not caught up with its own writes.
	var rv atomic.Int64
	client.PrependReactor("*", "microvms", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetVerb() == "create" || action.GetVerb() == "update" {
			obj := action.(interface{ GetObject() runtime.Object }).GetObject()
			obj.(metav1.Object).SetResourceVersion(strconv.FormatInt(rv.Add(1), 10))
		}
		return false, nil, nil
	})
	for _, vm := range objs {
		if _, err := client.ComputeV1alpha1().MicroVMs(vm.Namespace).Create(ctx, vm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	cfg.NodeName, cfg.Client = testNode, client
	if d != nil {
		cfg.Driver = d.Serve(t)
	}
	m := NewManager(cfg)
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return &harness{t: t, ctx: ctx, client: client, driver: d, mgr: m}
}

func (h *harness) get(name string) *computev1alpha1.MicroVM {
	vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return vm
}

func (h *harness) consistently(what string, d time.Duration, cond func() bool) {
	h.t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if !cond() {
			h.t.Fatalf("no longer %s", what)
		}
	}
}

func (h *harness) eventually(what string, cond func() bool) {
	h.t.Helper()
	if err := wait.PollUntilContextTimeout(h.ctx, 10*time.Millisecond, wait.ForeverTestTimeout, true,
		func(context.Context) (bool, error) { return cond(), nil }); err != nil {
		h.t.Fatalf("timed out waiting for %s", what)
	}
}

// statusPatches counts status writes per MicroVM name.
func (h *harness) statusPatches() map[string]int {
	out := map[string]int{}
	for _, a := range h.client.Actions() {
		if p, ok := a.(clienttesting.PatchAction); ok && p.GetSubresource() == "status" {
			out[p.GetName()]++
		}
	}
	return out
}

func running(vm *computev1alpha1.MicroVM) bool {
	return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMRunning
}

func TestRunReportsOnceWithDualStackAddresses(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1), newVM("b", 1))
	h.eventually("both running", func() bool { return running(h.get("a")) && running(h.get("b")) })

	vm := h.get("a")
	if len(vm.Status.Addresses) != 2 || vm.Status.Addresses[0].IP != "10.244.1.7" || vm.Status.Addresses[1].IP != "fd00:10:244:1::7" {
		t.Errorf("addresses = %v, want one IPv4 and one IPv6", vm.Status.Addresses)
	}
	if len(vm.Status.Conditions) != 1 || vm.Status.Conditions[0].Type != computev1alpha1.MicroVMConditionReady ||
		vm.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Errorf("conditions = %v, want Ready=True", vm.Status.Conditions)
	}
	if vm.Status.ObservedGeneration == nil || *vm.Status.ObservedGeneration != 1 {
		t.Errorf("observedGeneration = %v, want 1", vm.Status.ObservedGeneration)
	}
	// Let any redundant reconciles happen before counting writes.
	time.Sleep(200 * time.Millisecond)
	for _, a := range h.client.Actions() {
		if p, ok := a.(clienttesting.PatchAction); ok && !strings.Contains(string(p.GetPatch()), `"uid":"uid-`) {
			t.Errorf("status patch without a UID precondition: %s", p.GetPatch())
		}
	}
	if run, _, _ := h.driver.Counts(); run != 2 {
		t.Errorf("RunVM called %d times, want 2", run)
	}
	for name, n := range h.statusPatches() {
		if n != 1 {
			t.Errorf("%s: %d status writes, want 1", name, n)
		}
	}
}

// TestStatusChangedElsewhereIsRestored has another writer mark a running MicroVM not
// ready, as a controller does when the node stops reporting, and checks that the
// manager writes the driver's view back.
func TestStatusChangedElsewhereIsRestored(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1))
	h.eventually("a running", func() bool { return running(h.get("a")) })
	vm := h.get("a")
	meta.SetStatusCondition(&vm.Status.Conditions, metav1.Condition{
		Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionFalse,
		Reason: "NodeNotReady", Message: "node node-1 is not ready", ObservedGeneration: vm.Generation,
	})
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("a ready again", func() bool {
		vm := h.get("a")
		return vm != nil && meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
	})
}

