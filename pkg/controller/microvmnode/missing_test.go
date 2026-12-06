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

package microvmnode

import (
	"context"
	"fmt"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	clienttesting "k8s.io/client-go/testing"
)

func TestNodeUnknownToInformerKeepsMicroVMs(t *testing.T) {
	vm := newMicroVM("on-new", "new", metav1.ConditionTrue)
	h := start(t, []runtime.Object{newNode("new", v1.ConditionTrue), vm}, []runtime.Object{vm})
	h.sync("new")
	h.clock.Step(testQuarantine)
	h.sync("new")
	if h.get("on-new") == nil {
		t.Fatal("deleted the MicroVMs of a node that the API server still has")
	}
}

// TestRun drives the controller through its event handlers: a node going not ready,
// then being deleted.
func TestRun(t *testing.T) {
	h := start(t, []runtime.Object{newNode("n1", v1.ConditionTrue), newMicroVM("vm", "n1", metav1.ConditionTrue)}, nil)
	go h.c.Run(h.ctx, 1)
	eventually := func(what string, cond func() bool) {
		t.Helper()
		if err := wait.PollUntilContextTimeout(h.ctx, 10*time.Millisecond, wait.ForeverTestTimeout, true,
			func(context.Context) (bool, error) { return cond(), nil }); err != nil {
			t.Fatalf("timed out waiting for %s", what)
		}
	}

	setReady := func(status v1.ConditionStatus, at int64) {
		t.Helper()
		node := newNode("n1", status)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Unix(at, 0))
		if _, err := h.client.CoreV1().Nodes().UpdateStatus(h.ctx, node, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// A node that reports itself not ready keeps a kubelet that maintains its
	// MicroVMs' status, so they are left alone.
	setReady(v1.ConditionFalse, 1000)
	h.waitForInformer(func() bool {
		n, err := h.c.nodeLister.Get("n1")
		return err == nil && n.Status.Conditions[0].Status == v1.ConditionFalse
	})
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if got := h.readyReason("vm"); got != "True/GuestReady" {
			t.Fatalf("Ready = %q on a node that reports itself not ready, want it left True/GuestReady", got)
		}
	}
	// The kubelet then stops reporting: a new transition, to Unknown.
	setReady(v1.ConditionUnknown, 2000)
	eventually("vm not ready", func() bool { return h.readyReason("vm") == "False/"+ReasonNodeNotReady })

	if err := h.client.CoreV1().Nodes().Delete(h.ctx, "n1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	// Step the clock until the quarantine has passed for the controller's first sighting.
	eventually("vm deleted", func() bool {
		h.clock.Step(time.Second)
		vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, "vm", metav1.GetOptions{})
		return vm == nil || apierrors.IsNotFound(err)
	})
}

func TestMarkNotReadyAndDeleteParallelMultiNamespace(t *testing.T) {
	node := newNode("n1", v1.ConditionUnknown)
	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Unix(1000, 0))
	objs := []runtime.Object{node}
	const nVMs = 96
	for i := range nVMs {
		vm := newMicroVM(fmt.Sprintf("vm-%03d", i), "n1", metav1.ConditionTrue)
		if i%2 == 1 {
			vm.Namespace = "ns2"
		}
		objs = append(objs, vm)
	}
	h := start(t, objs, nil)

	// Inject a transient error on one VM and ensure sync fails without recording markedFor.
	failOnce := true
	h.client.PrependReactor("update", "microvms", func(action clienttesting.Action) (bool, runtime.Object, error) {
		upd := action.(clienttesting.UpdateAction).GetObject().(*computev1alpha1.MicroVM)
		if failOnce && upd.Name == "vm-010" {
			failOnce = false
			return true, nil, apierrors.NewServiceUnavailable("transient")
		}
		return false, nil, nil
	})
	if err := h.c.sync(h.ctx, "n1"); err == nil {
		t.Fatal("expected sync error when one UpdateStatus fails")
	}
	if h.c.marked("n1", node.Status.Conditions[0].LastTransitionTime) {
		t.Fatal("node was marked despite partial UpdateStatus failure")
	}

	// Retry succeeds and marks all MicroVMs across both namespaces.
	h.sync("n1")
	for i := range nVMs {
		ns := "ns"
		if i%2 == 1 {
			ns = "ns2"
		}
		vm, err := h.client.ComputeV1alpha1().MicroVMs(ns).Get(h.ctx, fmt.Sprintf("vm-%03d", i), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ReasonNodeNotReady {
			t.Fatalf("%s/%s: unexpected Ready condition %+v", ns, vm.Name, cond)
		}
	}

	// Delete the node and ensure parallel syncMissingNode removes all MicroVMs across namespaces.
	if err := h.client.CoreV1().Nodes().Delete(h.ctx, "n1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitForInformer(func() bool {
		_, err := h.c.nodeLister.Get("n1")
		return apierrors.IsNotFound(err)
	})
	h.sync("n1")
	h.clock.Step(testQuarantine)
	h.sync("n1")
	for _, ns := range []string{"ns", "ns2"} {
		list, err := h.client.ComputeV1alpha1().MicroVMs(ns).List(h.ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Items) != 0 {
			t.Fatalf("namespace %s still has %d MicroVMs after node deletion", ns, len(list.Items))
		}
	}
}
