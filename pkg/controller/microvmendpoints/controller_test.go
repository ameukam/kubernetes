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
	"fmt"
	"maps"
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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2/ktesting"
	"k8s.io/utils/ptr"
)

func newService(selector string, families ...v1.IPFamily) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns", Name: "web", UID: "uid-web", Labels: map[string]string{"team": "a"},
			Annotations: map[string]string{computev1alpha1.MicroVMSelectorAnnotation: selector},
		},
		Spec: v1.ServiceSpec{
			IPFamilies: families,
			Ports: []v1.ServicePort{
				{Name: "http", Protocol: v1.ProtocolTCP, Port: 80, TargetPort: intstr.FromInt32(8080)},
				{Name: "metrics", Protocol: v1.ProtocolTCP, Port: 9090, TargetPort: intstr.FromString("metrics")},
				{Name: "dns", Protocol: v1.ProtocolUDP, Port: 53},
			},
		},
	}
}

// newMicroVM returns a MicroVM labeled app=<app> on node1 that reports addresses and,
// if ready is not empty, a Ready condition.
func newMicroVM(name, app string, ready metav1.ConditionStatus, addresses ...string) *computev1alpha1.MicroVM {
	vm := &computev1alpha1.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + name), Labels: map[string]string{"app": app}},
		Spec:       computev1alpha1.MicroVMSpec{NodeName: "node1"},
	}
	for _, a := range addresses {
		vm.Status.Addresses = append(vm.Status.Addresses, computev1alpha1.MicroVMAddress{IP: a})
	}
	if ready != "" {
		vm.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.MicroVMConditionReady, Status: ready, Reason: "Test"}}
	}
	return vm
}

func newNode(name string, ready v1.ConditionStatus) *v1.Node {
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     v1.NodeStatus{Conditions: []v1.NodeCondition{{Type: v1.NodeReady, Status: ready}}},
	}
}

type harness struct {
	t        *testing.T
	ctx      context.Context
	client   *fake.Clientset
	c        *Controller
	recorder *record.FakeRecorder
}

// start runs a controller against a fake API server holding objs and, unless objs
// has its own, a Ready node1, which newMicroVM binds MicroVMs to.
func start(t *testing.T, objs ...runtime.Object) *harness {
	t.Helper()
	_, ctx := ktesting.NewTestContext(t)
	ctx, cancel := context.WithCancel(ctx)
	if !slices.ContainsFunc(objs, func(obj runtime.Object) bool {
		node, ok := obj.(*v1.Node)
		return ok && node.Name == "node1"
	}) {
		objs = append(objs, newNode("node1", v1.ConditionTrue))
	}
	client := fake.NewClientset(objs...)
	factory := informers.NewSharedInformerFactory(client, 0)
	c, err := New(client, factory.Core().V1().Services(), factory.Compute().V1alpha1().MicroVMs(), factory.Discovery().V1().EndpointSlices(), factory.Core().V1().Nodes())
	if err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	t.Cleanup(func() {
		cancel()
		factory.Shutdown()
	})
	factory.WaitForCacheSync(ctx.Done())
	recorder := record.NewFakeRecorder(100)
	c.recorder = recorder
	return &harness{t: t, ctx: ctx, client: client, c: c, recorder: recorder}
}

func (h *harness) get(name string) *computev1alpha1.MicroVM {
	h.t.Helper()
	vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, name, metav1.GetOptions{})
	if err != nil {
		h.t.Fatal(err)
	}
	return vm
}

// drainQueue empties the queue once the event handlers have delivered the events of
// the informers' initial lists, which they can still be doing after the caches sync.
func (h *harness) drainQueue() {
	h.t.Helper()
	for quiet := time.Now(); time.Since(quiet) < 100*time.Millisecond; {
		if h.c.queue.Len() == 0 {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		key, _ := h.c.queue.Get()
		h.c.queue.Done(key)
		h.c.queue.Forget(key)
		quiet = time.Now()
	}
}

// events returns the events recorded so far.
func (h *harness) events() []string {
	var out []string
	for {
		select {
		case e := <-h.recorder.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// sync runs one reconcile of the Service once the controller's informers have caught
// up with the API server.
func (h *harness) sync() {
	h.t.Helper()
	h.waitForInformers()
	if err := h.c.sync(h.ctx, types.NamespacedName{Namespace: "ns", Name: "web"}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) waitForInformers() {
	h.t.Helper()
	// The fake API server does not set resource versions, so compare contents.
	if err := wait.PollUntilContextTimeout(h.ctx, 5*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		apiVMs, err := h.client.ComputeV1alpha1().MicroVMs("ns").List(h.ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		cachedVMs, err := h.c.microVMLister.List(labels.Everything())
		if err != nil || len(cachedVMs) != len(apiVMs.Items) {
			return false, err
		}
		for _, vm := range apiVMs.Items {
			cached, err := h.c.microVMLister.MicroVMs("ns").Get(vm.Name)
			if err != nil || !equality.Semantic.DeepEqual(cached.Status, vm.Status) || !equality.Semantic.DeepEqual(cached.Labels, vm.Labels) {
				return false, nil
			}
		}
		apiNodes, err := h.client.CoreV1().Nodes().List(h.ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, node := range apiNodes.Items {
			cached, err := h.c.nodeLister.Get(node.Name)
			if err != nil || !equality.Semantic.DeepEqual(cached.Status.Conditions, node.Status.Conditions) {
				return false, nil
			}
		}
		apiSlices, err := h.client.DiscoveryV1().EndpointSlices("ns").List(h.ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		cached, err := h.c.sliceLister.EndpointSlices("ns").List(labels.Everything())
		if err != nil {
			return false, err
		}
		if len(apiSlices.Items) != len(cached) {
			return false, nil
		}
		for _, s := range cached {
			got, err := h.client.DiscoveryV1().EndpointSlices("ns").Get(h.ctx, s.Name, metav1.GetOptions{})
			if err != nil || !sameSlice(got, s) {
				return false, nil
			}
		}
		return true, nil
	}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) slices() map[string]*discoveryv1.EndpointSlice {
	h.t.Helper()
	list, err := h.client.DiscoveryV1().EndpointSlices("ns").List(h.ctx, metav1.ListOptions{})
	if err != nil {
		h.t.Fatal(err)
	}
	out := map[string]*discoveryv1.EndpointSlice{}
	for i := range list.Items {
		out[list.Items[i].Name] = &list.Items[i]
	}
	return out
}

func (h *harness) writes() int {
	n := 0
	for _, a := range h.client.Actions() {
		if a.GetResource().Resource == "endpointslices" && a.GetVerb() != "list" && a.GetVerb() != "watch" && a.GetVerb() != "get" {
			n++
		}
	}
	return n
}

func endpoint(name, ip string, ready, serving, terminating bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{ip},
		Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &serving, Terminating: &terminating},
		NodeName:   ptr.To("node1"),
		TargetRef: &v1.ObjectReference{
			APIVersion: "compute.k8s.io/v1alpha1", Kind: "MicroVM", Namespace: "ns", Name: name, UID: types.UID("uid-" + name),
		},
	}
}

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

func keys(m map[string]*discoveryv1.EndpointSlice) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func sizes(m map[string]*discoveryv1.EndpointSlice) map[string]int {
	out := map[string]int{}
	for k, s := range m {
		out[k] = len(s.Endpoints)
	}
	return out
}
