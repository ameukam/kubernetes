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
	"slices"
	"testing"
	"time"


	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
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
