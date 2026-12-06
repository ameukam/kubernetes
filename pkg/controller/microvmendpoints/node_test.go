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

package microvmendpoints

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
)

// TestNodeReadiness checks that the endpoints of MicroVMs on a node that is not Ready
// do not serve, and that a node becoming not ready rewrites only the slice that holds
// its MicroVMs.
func TestNodeReadiness(t *testing.T) {
	onNode2 := newMicroVM("b", "web", metav1.ConditionTrue, "10.0.0.2")
	onNode2.Spec.NodeName = "node2"
	onMissingNode := newMicroVM("c", "web", metav1.ConditionTrue, "10.0.0.3")
	onMissingNode.Spec.NodeName = "gone"
	h := start(t, newService("app=web"), newNode("node2", v1.ConditionUnknown),
		newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"), onNode2, onMissingNode)
	h.sync()
	onNode := func(ep discoveryv1.Endpoint, node string) discoveryv1.Endpoint {
		ep.NodeName = ptr.To(node)
		return ep
	}
	want := []discoveryv1.Endpoint{
		endpoint("a", "10.0.0.1", true, true, false),
		onNode(endpoint("b", "10.0.0.2", false, false, false), "node2"),
		onNode(endpoint("c", "10.0.0.3", false, false, false), "gone"),
	}
	if diff := cmp.Diff(want, h.slices()["web-microvm-ipv4-0"].Endpoints); diff != "" {
		t.Errorf("endpoints (-want +got):\n%s", diff)
	}

	writes := h.writes()
	if _, err := h.client.CoreV1().Nodes().UpdateStatus(h.ctx, newNode("node1", v1.ConditionFalse), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.sync()
	want[0] = endpoint("a", "10.0.0.1", false, false, false)
	if diff := cmp.Diff(want, h.slices()["web-microvm-ipv4-0"].Endpoints); diff != "" {
		t.Errorf("endpoints after node1 became not ready (-want +got):\n%s", diff)
	}
	if n := h.writes() - writes; n != 1 {
		t.Errorf("%d EndpointSlice writes, want 1", n)
	}
}

// TestRun drives the controller through its event handlers: a MicroVM becoming ready,
// a slice deleted by someone else, and the MicroVM's node becoming not ready.
func TestRun(t *testing.T) {
	h := start(t, newService("app=web"), newMicroVM("a", "web", metav1.ConditionFalse, "10.0.0.1"))
	go h.c.Run(h.ctx, 1)
	readyEndpoints := func() int {
		slice, err := h.client.DiscoveryV1().EndpointSlices("ns").Get(h.ctx, "web-microvm-ipv4-0", metav1.GetOptions{})
		if err != nil {
			return -1
		}
		n := 0
		for _, ep := range slice.Endpoints {
			if ptr.Deref(ep.Conditions.Ready, false) {
				n++
			}
		}
		return n
	}
	eventually := func(what string, cond func() bool) {
		t.Helper()
		if err := wait.PollUntilContextTimeout(h.ctx, 10*time.Millisecond, wait.ForeverTestTimeout, true,
			func(context.Context) (bool, error) { return cond(), nil }); err != nil {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
	eventually("the slice", func() bool { return readyEndpoints() == 0 })

	vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, "a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	meta.SetStatusCondition(&vm.Status.Conditions, metav1.Condition{Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionTrue, Reason: "Test"})
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("a ready endpoint", func() bool { return readyEndpoints() == 1 })

	if err := h.client.DiscoveryV1().EndpointSlices("ns").Delete(h.ctx, "web-microvm-ipv4-0", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("the slice to be written again", func() bool { return readyEndpoints() == 1 })

	// A MicroVM on a node that does not exist yet serves once the node registers.
	onNode2 := newMicroVM("b", "web", metav1.ConditionTrue, "10.0.0.2")
	onNode2.Spec.NodeName = "node2"
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, onNode2, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("b's endpoint, not serving", func() bool {
		slice, err := h.client.DiscoveryV1().EndpointSlices("ns").Get(h.ctx, "web-microvm-ipv4-0", metav1.GetOptions{})
		return err == nil && len(slice.Endpoints) == 2 && readyEndpoints() == 1
	})
	if _, err := h.client.CoreV1().Nodes().Create(h.ctx, newNode("node2", v1.ConditionTrue), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("b ready once node2 registers", func() bool { return readyEndpoints() == 2 })
	if err := h.client.CoreV1().Nodes().Delete(h.ctx, "node2", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("b not ready once node2 is gone", func() bool { return readyEndpoints() == 1 })

	if _, err := h.client.CoreV1().Nodes().UpdateStatus(h.ctx, newNode("node1", v1.ConditionUnknown), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually("no ready endpoint once the node is not ready", func() bool { return readyEndpoints() == 0 })
}

// TestTerminatingOnNotReadyNode checks that a terminating MicroVM on a not-ready node
// reports Ready=false, Serving=false, and Terminating=true.
func TestTerminatingOnNotReadyNode(t *testing.T) {
	now := metav1.Now()
	vm := newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1")
	vm.DeletionTimestamp = &now
	h := start(t, newNode("node1", v1.ConditionFalse), newService("app=web"), vm)
	h.sync()
	want := []discoveryv1.Endpoint{endpoint("a", "10.0.0.1", false, false, true)}
	if diff := cmp.Diff(want, h.slices()["web-microvm-ipv4-0"].Endpoints); diff != "" {
		t.Errorf("endpoints (-want +got):\n%s", diff)
	}
}

// TestForgetServiceEvictsCachedSelector checks that deleting a Service removes its
// parsed selector from the controller cache.
func TestForgetServiceEvictsCachedSelector(t *testing.T) {
	svc := newService("app=web")
	h := start(t, svc, newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"))
	h.sync()
	key := types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}
	h.c.mu.Lock()
	_, cached := h.c.selectors[key]
	h.c.mu.Unlock()
	if !cached {
		t.Fatal("expected selector to be cached after sync")
	}
	h.c.forgetService(svc)
	h.c.mu.Lock()
	_, stillCached := h.c.selectors[key]
	h.c.mu.Unlock()
	if stillCached {
		t.Error("selector remained cached after forgetService")
	}
}

