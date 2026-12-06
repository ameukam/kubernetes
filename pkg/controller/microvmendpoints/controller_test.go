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
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func TestEndpointsFromMicroVMs(t *testing.T) {
	terminating := newMicroVM("c", "web", metav1.ConditionTrue, "10.0.0.3")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	// A failed MicroVM is left out even if its node did not clear its addresses.
	failed := newMicroVM("e", "web", metav1.ConditionFalse, "10.0.0.5")
	failed.Status.Phase = computev1alpha1.MicroVMFailed
	h := start(t,
		newService("app=web", v1.IPv4Protocol, v1.IPv6Protocol),
		newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1", "fd00::1"),
		newMicroVM("b", "web", metav1.ConditionFalse, "10.0.0.2"),
		terminating,
		newMicroVM("d", "other", metav1.ConditionTrue, "10.0.0.4"),
		failed,
	)
	h.sync()

	got := h.slices()
	if len(got) != 2 {
		t.Fatalf("got slices %v, want web-microvm-ipv4-0 and web-microvm-ipv6-0", keys(got))
	}
	v4, v6 := got["web-microvm-ipv4-0"], got["web-microvm-ipv6-0"]
	if v4 == nil || v6 == nil {
		t.Fatalf("got slices %v, want web-microvm-ipv4-0 and web-microvm-ipv6-0", keys(got))
	}
	wantV4 := []discoveryv1.Endpoint{
		endpoint("a", "10.0.0.1", true, true, false),
		endpoint("b", "10.0.0.2", false, false, false),
		endpoint("c", "10.0.0.3", false, true, true),
	}
	if diff := cmp.Diff(wantV4, v4.Endpoints); diff != "" {
		t.Errorf("IPv4 endpoints (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]discoveryv1.Endpoint{endpoint("a", "fd00::1", true, true, false)}, v6.Endpoints); diff != "" {
		t.Errorf("IPv6 endpoints (-want +got):\n%s", diff)
	}
	wantPorts := []discoveryv1.EndpointPort{
		{Name: ptr.To("http"), Protocol: ptr.To(v1.ProtocolTCP), Port: ptr.To[int32](8080)},
		{Name: ptr.To("dns"), Protocol: ptr.To(v1.ProtocolUDP), Port: ptr.To[int32](53)},
	}
	if diff := cmp.Diff(wantPorts, v4.Ports); diff != "" {
		t.Errorf("ports (-want +got):\n%s", diff)
	}
	wantLabels := map[string]string{"team": "a", discoveryv1.LabelServiceName: "web", discoveryv1.LabelManagedBy: ManagedBy}
	if diff := cmp.Diff(wantLabels, v4.Labels); diff != "" {
		t.Errorf("labels (-want +got):\n%s", diff)
	}
	if ref := metav1.GetControllerOf(v4); ref == nil || ref.Kind != "Service" || ref.Name != "web" {
		t.Errorf("controller reference = %+v, want the Service", ref)
	}

	writes := h.writes()
	h.sync()
	if n := h.writes() - writes; n != 0 {
		t.Errorf("an unchanged Service caused %d more EndpointSlice writes", n)
	}
}

func TestServiceStopsSelectingMicroVMs(t *testing.T) {
	for name, change := range map[string]func(*v1.Service){
		"annotation removed": func(svc *v1.Service) { delete(svc.Annotations, computev1alpha1.MicroVMSelectorAnnotation) },
		"selector added":     func(svc *v1.Service) { svc.Spec.Selector = map[string]string{"app": "web"} },
		"invalid selector":   func(svc *v1.Service) { svc.Annotations[computev1alpha1.MicroVMSelectorAnnotation] = "app in (" },
	} {
		t.Run(name, func(t *testing.T) {
			svc := newService("app=web")
			h := start(t, svc, newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"))
			h.sync()
			if len(h.slices()) != 1 {
				t.Fatalf("got slices %v, want one", keys(h.slices()))
			}
			svc = svc.DeepCopy()
			change(svc)
			updated, err := h.client.CoreV1().Services("ns").Update(h.ctx, svc, metav1.UpdateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := wait.PollUntilContextTimeout(h.ctx, 5*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
				// The fake API server does not set resource versions, so compare contents.
				cached, err := h.c.serviceLister.Services("ns").Get("web")
				return err == nil && equality.Semantic.DeepEqual(cached.Annotations, updated.Annotations) &&
					equality.Semantic.DeepEqual(cached.Spec.Selector, updated.Spec.Selector), nil
			}); err != nil {
				t.Fatal(err)
			}
			h.sync()
			if got := h.slices(); len(got) != 0 {
				t.Errorf("slices left after the Service stopped selecting MicroVMs: %v", keys(got))
			}
			wantEvent := name == "invalid selector"
			if events := h.events(); wantEvent != slices.ContainsFunc(events, func(e string) bool {
				return strings.HasPrefix(e, "Warning InvalidMicroVMSelector ")
			}) {
				t.Errorf("events = %q, want an InvalidMicroVMSelector warning: %v", events, wantEvent)
			}
		})
	}
}

// TestWriteFailuresAreReported checks that a Service whose slices cannot be written
// gets a warning event, and that the sync fails so that it is retried.
func TestWriteFailuresAreReported(t *testing.T) {
	h := start(t, newService("app=web"), newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"))
	h.client.PrependReactor("create", "endpointslices", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("etcd is down")
	})
	h.waitForInformers()
	if err := h.c.sync(h.ctx, types.NamespacedName{Namespace: "ns", Name: "web"}); err == nil {
		t.Fatal("sync succeeded although no slice could be written")
	}
	if events := h.events(); len(events) != 1 || !strings.HasPrefix(events[0], "Warning FailedToUpdateEndpointSlices ") {
		t.Errorf("events = %q, want one FailedToUpdateEndpointSlices warning", events)
	}
}

// TestStaleCacheIsNotReported checks that writes refused because the slice cache
// lagged behind an earlier write are retried without a warning event.
func TestStaleCacheIsNotReported(t *testing.T) {
	for _, tc := range []struct {
		verb string
		err  error
	}{
		{"create", apierrors.NewAlreadyExists(discoveryv1.Resource("endpointslices"), "web-microvm-ipv4-0")},
		{"update", apierrors.NewConflict(discoveryv1.Resource("endpointslices"), "web-microvm-ipv4-0", errors.New("modified"))},
	} {
		t.Run(tc.verb, func(t *testing.T) {
			h := start(t, newService("app=web"), newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"))
			if tc.verb == "update" {
				h.sync()
				vm := h.get("a")
				vm.Status.Conditions[0].Status = metav1.ConditionFalse
				if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			h.client.PrependReactor(tc.verb, "endpointslices", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.err
			})
			h.waitForInformers()
			if err := h.c.sync(h.ctx, types.NamespacedName{Namespace: "ns", Name: "web"}); !errors.Is(err, errStaleCache) {
				t.Errorf("sync = %v, want errStaleCache", err)
			}
			if events := h.events(); len(events) != 0 {
				t.Errorf("events = %q, want none", events)
			}
		})
	}
}

// TestUpdatesThatChangeNoEndpointAreIgnored checks that a MicroVM update queues its
// Services only when it changes an endpoint.
func TestUpdatesThatChangeNoEndpointAreIgnored(t *testing.T) {
	onDownNode := newMicroVM("b", "web", metav1.ConditionTrue, "10.0.0.2")
	onDownNode.Spec.NodeName = "node2"
	h := start(t, newService("app=web"), newNode("node2", v1.ConditionFalse), newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1"), onDownNode)
	notReady := func(vm *computev1alpha1.MicroVM) { vm.Status.Conditions[0].Status = metav1.ConditionFalse }
	for _, step := range []struct {
		what   string
		name   string
		change func(*computev1alpha1.MicroVM)
		queued int
	}{
		{"a message changes", "a", func(vm *computev1alpha1.MicroVM) { vm.Status.Conditions[0].Message = "still fine" }, 0},
		{"b turns not ready on a node that is not ready", "b", notReady, 0},
		{"a turns not ready", "a", notReady, 1},
		{"a gets another label", "a", func(vm *computev1alpha1.MicroVM) { vm.Labels["tier"] = "front" }, 1},
	} {
		h.drainQueue()
		old := h.get(step.name)
		updated := old.DeepCopy()
		step.change(updated)
		h.c.updateMicroVM(old, updated)
		if n := h.c.queue.Len(); n != step.queued {
			t.Errorf("%s: %d Services queued, want %d", step.what, n, step.queued)
		}
	}
}

