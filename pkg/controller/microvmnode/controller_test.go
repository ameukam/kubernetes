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
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2/ktesting"
	testingclock "k8s.io/utils/clock/testing"
)

const testQuarantine = 40 * time.Second

func newNode(name string, ready v1.ConditionStatus) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: ready}}},
	}
}

// newMicroVM returns a MicroVM bound to nodeName. A non-empty ready makes it Running
// with that Ready condition.
func newMicroVM(name, nodeName string, ready metav1.ConditionStatus) *computev1alpha1.MicroVM {
	vm := &computev1alpha1.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name), Generation: 1},
		Spec:       computev1alpha1.MicroVMSpec{NodeName: nodeName},
	}
	if ready != "" {
		vm.Status.Phase = computev1alpha1.MicroVMRunning
		vm.Status.Conditions = []metav1.Condition{{
			Type: computev1alpha1.MicroVMConditionReady, Status: ready, Reason: "GuestReady",
			ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
		}}
	}
	return vm
}

type harness struct {
	t      *testing.T
	ctx    context.Context
	client *fake.Clientset
	clock  *testingclock.FakeClock
	c      *Controller
}

// start runs a controller against a fake API server holding objs. Its informers read
// from informerObjs instead when that is not nil, to model informers that lag.
func start(t *testing.T, objs, informerObjs []runtime.Object) *harness {
	t.Helper()
	_, ctx := ktesting.NewTestContext(t)
	ctx, cancel := context.WithCancel(ctx)
	client := fake.NewClientset(objs...)
	var informerClient kubernetes.Interface = client
	if informerObjs != nil {
		informerClient = fake.NewClientset(informerObjs...)
	}
	factory := informers.NewSharedInformerFactory(informerClient, 0)
	clk := testingclock.NewFakeClock(time.Now())
	c, err := New(client, factory.Core().V1().Nodes(), factory.Compute().V1alpha1().MicroVMs(), testQuarantine, clk)
	if err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	t.Cleanup(func() {
		cancel()
		factory.Shutdown()
	})
	factory.WaitForCacheSync(ctx.Done())
	return &harness{t: t, ctx: ctx, client: client, clock: clk, c: c}
}

func (h *harness) sync(nodeName string) {
	h.t.Helper()
	if err := h.c.sync(h.ctx, nodeName); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) waitForInformer(done func() bool) {
	h.t.Helper()
	if err := wait.PollUntilContextTimeout(h.ctx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		return done(), nil
	}); err != nil {
		h.t.Fatal("the informer did not catch up")
	}
}

func (h *harness) get(name string) *computev1alpha1.MicroVM {
	h.t.Helper()
	vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return vm
}

func (h *harness) readyReason(name string) string {
	h.t.Helper()
	vm := h.get(name)
	if vm == nil {
		h.t.Fatalf("%s was deleted", name)
	}
	cond := meta.FindStatusCondition(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
	if cond == nil {
		return ""
	}
	return string(cond.Status) + "/" + cond.Reason
}

// TestUnknownNodeMarksReadyMicroVMs checks that only the MicroVMs of a node whose
// kubelet stopped reporting are marked not ready: a node that reports itself not
// ready still has a kubelet that keeps their status.
func TestUnknownNodeMarksReadyMicroVMs(t *testing.T) {
	objs := []runtime.Object{
		newNode("down", v1.ConditionFalse),
		newNode("unknown", v1.ConditionUnknown),
		newNode("up", v1.ConditionTrue),
		newMicroVM("on-down", "down", metav1.ConditionTrue),
		newMicroVM("on-unknown", "unknown", metav1.ConditionTrue),
		newMicroVM("pending-on-unknown", "unknown", ""),
		newMicroVM("on-up", "up", metav1.ConditionTrue),
	}
	h := start(t, objs, nil)
	for _, node := range []string{"down", "unknown", "up"} {
		h.sync(node)
	}
	for name, want := range map[string]string{
		"on-down":            "True/GuestReady",
		"on-unknown":         "False/" + ReasonNodeNotReady,
		"pending-on-unknown": "",
		"on-up":              "True/GuestReady",
	} {
		if got := h.readyReason(name); got != want {
			t.Errorf("%s: Ready = %q, want %q", name, got, want)
		}
	}
	if phase := h.get("on-unknown").Status.Phase; phase != computev1alpha1.MicroVMRunning {
		t.Errorf("on-unknown: phase = %q, want it left at Running", phase)
	}
}

// TestMarksOncePerTransition sets a marked MicroVM ready again while its node stays
// Unknown, and checks that the controller leaves it ready until the node's next
// transition.
func TestMarksOncePerTransition(t *testing.T) {
	node := newNode("down", v1.ConditionUnknown)
	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Unix(1000, 0))
	h := start(t, []runtime.Object{node, newMicroVM("a", "down", metav1.ConditionTrue)}, nil)
	h.sync("down")
	if got := h.readyReason("a"); got != "False/"+ReasonNodeNotReady {
		t.Fatalf("Ready = %q, want False/%s", got, ReasonNodeNotReady)
	}

	vm := h.get("a")
	meta.SetStatusCondition(&vm.Status.Conditions, metav1.Condition{
		Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionTrue, Reason: "GuestReady", ObservedGeneration: 1,
	})
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitForInformer(func() bool {
		obj, ok, _ := h.c.microVMs.GetByKey("ns/a")
		return ok && meta.IsStatusConditionTrue(obj.(*computev1alpha1.MicroVM).Status.Conditions, computev1alpha1.MicroVMConditionReady)
	})
	h.sync("down")
	if got := h.readyReason("a"); got != "True/GuestReady" {
		t.Errorf("Ready = %q after the manager set it again, want it left True/GuestReady", got)
	}

	node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Unix(2000, 0))
	if _, err := h.client.CoreV1().Nodes().UpdateStatus(h.ctx, node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitForInformer(func() bool {
		n, err := h.c.nodeLister.Get("down")
		return err == nil && n.Status.Conditions[0].LastTransitionTime.Unix() == 2000
	})
	h.sync("down")
	if got := h.readyReason("a"); got != "False/"+ReasonNodeNotReady {
		t.Errorf("Ready = %q after the node's next transition, want False/%s", got, ReasonNodeNotReady)
	}
}

func TestMissingNodeDeletesMicroVMsAfterQuarantine(t *testing.T) {
	h := start(t, []runtime.Object{newMicroVM("on-gone", "gone", metav1.ConditionTrue)}, nil)
	h.sync("gone")
	h.clock.Step(testQuarantine - time.Second)
	h.sync("gone")
	if h.get("on-gone") == nil {
		t.Fatal("deleted before the quarantine period ended")
	}
	h.clock.Step(time.Second)
	h.sync("gone")
	if h.get("on-gone") != nil {
		t.Fatal("not deleted after the quarantine period")
	}
}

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
