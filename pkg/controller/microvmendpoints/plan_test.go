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
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
)

// TestDroppedFamilySlicesAreDeleted checks that a Service that leaves dual-stack loses
// the slices of the family it dropped.
func TestDroppedFamilySlicesAreDeleted(t *testing.T) {
	svc := newService("app=web", v1.IPv4Protocol, v1.IPv6Protocol)
	h := start(t, svc, newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1", "fd00::1"))
	h.sync()
	if got := keys(h.slices()); len(got) != 2 {
		t.Fatalf("got slices %v, want one per family", got)
	}
	svc = svc.DeepCopy()
	svc.Spec.IPFamilies = []v1.IPFamily{v1.IPv4Protocol}
	if _, err := h.client.CoreV1().Services("ns").Update(h.ctx, svc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(h.ctx, 5*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		cached, err := h.c.serviceLister.Services("ns").Get("web")
		return err == nil && len(cached.Spec.IPFamilies) == 1, nil
	}); err != nil {
		t.Fatal(err)
	}
	h.sync()
	if got := keys(h.slices()); !slices.Equal(got, []string{"web-microvm-ipv4-0"}) {
		t.Errorf("got slices %v, want only web-microvm-ipv4-0", got)
	}
}

// TestSlicesKeepTheirEndpoints checks that endpoints stay in the slice that holds
// them, so that a change to a large Service rewrites only the slices it touches.
func TestSlicesKeepTheirEndpoints(t *testing.T) {
	newVM := func(name string, i int) *computev1alpha1.MicroVM {
		return newMicroVM(name, "web", metav1.ConditionTrue, fmt.Sprintf("10.0.%d.%d", i/250, i%250+1))
	}
	objs := []runtime.Object{newService("app=web")}
	for i := range 150 {
		objs = append(objs, newVM(fmt.Sprintf("vm-%03d", i), i))
	}
	h := start(t, objs...)
	h.sync()
	if got, want := sizes(h.slices()), map[string]int{"web-microvm-ipv4-0": 100, "web-microvm-ipv4-1": 50}; !maps.Equal(got, want) {
		t.Fatalf("got slices %v, want %v", got, want)
	}

	// The fake API server's watch panics once 100 events are pending, so writes
	// pause for the informers every 50.
	create := func(prefix string, from, n int) {
		for i := range n {
			if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM(fmt.Sprintf("%s-%03d", prefix, i), from+i), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if i%50 == 49 {
				h.waitForInformers()
			}
		}
	}
	remove := func(names ...string) {
		for i, name := range names {
			if err := h.client.ComputeV1alpha1().MicroVMs("ns").Delete(h.ctx, name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			if i%50 == 49 {
				h.waitForInformers()
			}
		}
	}
	for _, step := range []struct {
		what   string
		change func()
		want   map[string]int
		writes int
	}{{
		what: "60 removed from the first slice",
		change: func() {
			var names []string
			for i := range 60 {
				names = append(names, fmt.Sprintf("vm-%03d", i))
			}
			remove(names...)
		},
		want:   map[string]int{"web-microvm-ipv4-0": 40, "web-microvm-ipv4-1": 50},
		writes: 1,
	}, {
		what:   "one added that sorts first",
		change: func() { create("aaa", 150, 1) },
		want:   map[string]int{"web-microvm-ipv4-0": 41, "web-microvm-ipv4-1": 50},
		writes: 1,
	}, {
		what:   "70 added",
		change: func() { create("new", 151, 70) },
		want:   map[string]int{"web-microvm-ipv4-0": 100, "web-microvm-ipv4-1": 61},
		writes: 2,
	}, {
		what:   "50 added",
		change: func() { create("zzz", 221, 50) },
		want:   map[string]int{"web-microvm-ipv4-0": 100, "web-microvm-ipv4-1": 100, "web-microvm-ipv4-2": 11},
		writes: 2,
	}, {
		what: "all removed",
		change: func() {
			vms, err := h.client.ComputeV1alpha1().MicroVMs("ns").List(h.ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, vm := range vms.Items {
				names = append(names, vm.Name)
			}
			remove(names...)
		},
		want:   map[string]int{"web-microvm-ipv4-0": 0},
		writes: 3,
	}} {
		writes := h.writes()
		step.change()
		h.sync()
		if got := sizes(h.slices()); !maps.Equal(got, step.want) {
			t.Fatalf("%s: got slices %v, want %v", step.what, got, step.want)
		}
		if n := h.writes() - writes; n != step.writes {
			t.Errorf("%s: %d EndpointSlice writes, want %d", step.what, n, step.writes)
		}
	}
}

// TestPlanSlicesDeduplicatesExisting checks that an endpoint duplicated across two
// pre-existing slices is kept in only one slice after reconciliation.
func TestPlanSlicesDeduplicatesExisting(t *testing.T) {
	svc := newService("app=web")
	vmA := newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1")
	epA := endpoint("a", "10.0.0.1", true, true, false)
	mkSlice := func(name string) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "ns", Name: name,
				Labels: map[string]string{
					discoveryv1.LabelServiceName: svc.Name,
					discoveryv1.LabelManagedBy:   ManagedBy,
				},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   []discoveryv1.Endpoint{epA},
		}
	}
	h := start(t, svc, vmA, mkSlice("web-microvm-ipv4-0"), mkSlice("web-microvm-ipv4-1"))
	h.sync()
	got := h.slices()
	if len(got) != 1 || len(got["web-microvm-ipv4-0"].Endpoints) != 1 {
		t.Fatalf("got slices %v, want 1 slice with 1 deduplicated endpoint", sizes(got))
	}
}

// TestPlanSlicesPrefersDirtySlice checks that new endpoints are placed into a slice
// that is already changing before touching an unchanged slice with room.
func TestPlanSlicesPrefersDirtySlice(t *testing.T) {
	svc := newService("app=web")
	vmA := newMicroVM("a", "web", metav1.ConditionTrue, "10.0.0.1")
	vmB := newMicroVM("b", "web", metav1.ConditionTrue, "10.0.0.2")
	vmC := newMicroVM("c", "web", metav1.ConditionTrue, "10.0.0.3")
	vmE := newMicroVM("e", "web", metav1.ConditionTrue, "10.0.0.5")
	mkSlice := func(name string, eps ...discoveryv1.Endpoint) *discoveryv1.EndpointSlice {
		return &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "ns", Name: name,
				Labels: map[string]string{
					"team":                       "a",
					discoveryv1.LabelServiceName: svc.Name,
					discoveryv1.LabelManagedBy:   ManagedBy,
				},
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(svc, serviceGVK)},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   eps,
			Ports:       slicePorts(svc),
		}
	}
	slice0 := mkSlice("web-microvm-ipv4-0",
		endpoint("a", "10.0.0.1", true, true, false),
		endpoint("b", "10.0.0.2", true, true, false),
	)
	slice1 := mkSlice("web-microvm-ipv4-1",
		endpoint("c", "10.0.0.3", true, true, false),
		endpoint("d", "10.0.0.4", true, true, false),
	)
	// d is removed and e is added: slice1 already changes, so e should land in slice1
	// for 1 write instead of touching slice0 for 2 writes.
	h := start(t, svc, vmA, vmB, vmC, vmE, slice0, slice1)
	writes := h.writes()
	h.sync()
	if n := h.writes() - writes; n != 1 {
		t.Fatalf("%d EndpointSlice writes, want 1 (only dirty slice1 rewritten)", n)
	}
	got := h.slices()
	want0 := []discoveryv1.Endpoint{
		endpoint("a", "10.0.0.1", true, true, false),
		endpoint("b", "10.0.0.2", true, true, false),
	}
	want1 := []discoveryv1.Endpoint{
		endpoint("c", "10.0.0.3", true, true, false),
		endpoint("e", "10.0.0.5", true, true, false),
	}
	if diff := cmp.Diff(want0, got["web-microvm-ipv4-0"].Endpoints); diff != "" {
		t.Errorf("slice0 endpoints (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(want1, got["web-microvm-ipv4-1"].Endpoints); diff != "" {
		t.Errorf("slice1 endpoints (-want +got):\n%s", diff)
	}
}

