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

// Package microvmendpoints writes the EndpointSlices of Services that select
// MicroVMs, so that anything that routes to Services reaches the MicroVMs.
package microvmendpoints

import (
	"maps"
	"sync"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	computev1alpha1listers "k8s.io/client-go/listers/compute/v1alpha1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	endpointsliceutil "k8s.io/endpointslice/util"
	"k8s.io/kubernetes/pkg/controller"
)

// Controller reconciles the EndpointSlices of each Service that has no selector and
// carries the MicroVMSelectorAnnotation. Each selected MicroVM is an endpoint for
// every address it reports, one slice set per IP family of the Service, unless it
// failed, as Pods in a terminal phase are left out. An endpoint serves when the
// MicroVM's Ready condition is True and its node is Ready, and is ready when it also
// is not being deleted. Reading node readiness here takes the MicroVMs of a failed
// node out of rotation with one write per slice that holds them, rather than one
// status write per MicroVM. Only numeric target ports can be served: a MicroVM has no
// named ports.
type Controller struct {
	client        kubernetes.Interface
	services      cache.Indexer
	serviceLister corev1listers.ServiceLister
	microVMs      cache.Indexer
	microVMLister computev1alpha1listers.MicroVMLister
	nodeLister    corev1listers.NodeLister
	slices        cache.Indexer
	sliceLister   discoveryv1listers.EndpointSliceLister
	synced        []cache.InformerSynced
	queue         workqueue.TypedRateLimitingInterface[types.NamespacedName]
	broadcaster   record.EventBroadcaster
	recorder      record.EventRecorder
	sliceTracker  *endpointsliceutil.EndpointSliceTracker
	writeSem      chan struct{}

	mu sync.Mutex
	// selectors caches the parsed MicroVM selector of each opted-in Service, since
	// every MicroVM event is matched against all of those in its namespace.
	selectors map[types.NamespacedName]parsedSelector
}

type parsedSelector struct {
	raw      string
	selector labels.Selector
	err      error
}


// optedIn reports whether the Service asks for MicroVM endpoints.
func optedIn(svc *v1.Service) bool {
	_, ok := svc.Annotations[computev1alpha1.MicroVMSelectorAnnotation]
	return ok && len(svc.Spec.Selector) == 0
}

func (c *Controller) enqueueService(obj any) {
	if svc, ok := obj.(*v1.Service); ok {
		c.queue.Add(types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name})
	}
}

func (c *Controller) enqueueServicesOf(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	vm, ok := obj.(*computev1alpha1.MicroVM)
	if !ok {
		return
	}
	objs, err := c.services.ByIndex(optedInIndex, vm.Namespace)
	if err != nil {
		return
	}
	for _, obj := range objs {
		svc := obj.(*v1.Service)
		if selector, err := c.selectorFor(svc); err == nil && selector.Matches(labels.Set(vm.Labels)) {
			c.queue.Add(types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name})
		}
	}
}

// enqueueServicesOnNode enqueues the Services of the MicroVMs bound to a node whose
// readiness changed.
func (c *Controller) enqueueServicesOnNode(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	node, ok := obj.(*v1.Node)
	if !ok {
		return
	}
	vms, err := c.microVMs.ByIndex(controller.MicroVMNodeNameKeyIndex, node.Name)
	if err != nil || len(vms) == 0 {
		return
	}
	type pendingSvc struct {
		key      types.NamespacedName
		selector labels.Selector
	}
	byNS := map[string][]pendingSvc{}
	for _, item := range vms {
		vm, ok := item.(*computev1alpha1.MicroVM)
		if !ok {
			continue
		}
		pending, loaded := byNS[vm.Namespace]
		if !loaded {
			objs, err := c.services.ByIndex(optedInIndex, vm.Namespace)
			if err == nil && len(objs) > 0 {
				pending = make([]pendingSvc, 0, len(objs))
				for _, svcObj := range objs {
					svc := svcObj.(*v1.Service)
					if sel, err := c.selectorFor(svc); err == nil {
						pending = append(pending, pendingSvc{
							key:      types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name},
							selector: sel,
						})
					}
				}
			}
			byNS[vm.Namespace] = pending
		}
		if len(pending) == 0 {
			continue
		}
		vmLabels := labels.Set(vm.Labels)
		for i := 0; i < len(pending); {
			if pending[i].selector.Matches(vmLabels) {
				c.queue.Add(pending[i].key)
				pending[i] = pending[len(pending)-1]
				pending = pending[:len(pending)-1]
			} else {
				i++
			}
		}
		byNS[vm.Namespace] = pending
	}
}

// updateMicroVM enqueues the Services of a MicroVM whose update changes an endpoint.
func (c *Controller) updateMicroVM(oldObj, obj any) {
	oldVM, ok1 := oldObj.(*computev1alpha1.MicroVM)
	vm, ok2 := obj.(*computev1alpha1.MicroVM)
	if ok1 && ok2 && c.sameEndpoints(oldVM, vm) {
		return
	}
	// A label change can move the MicroVM between Services.
	c.enqueueServicesOf(oldObj)
	c.enqueueServicesOf(obj)
}

// sameEndpoints reports whether two versions of a MicroVM belong to the same Services
// and make the same endpoints. Most status writes change neither, such as the Ready
// condition of a MicroVM whose node is not ready.
func (c *Controller) sameEndpoints(a, b *computev1alpha1.MicroVM) bool {
	if a.Spec.NodeName != b.Spec.NodeName || !maps.Equal(a.Labels, b.Labels) {
		return false
	}
	nodeReady := c.nodeReady(b.Spec.NodeName)
	for _, family := range []v1.IPFamily{v1.IPv4Protocol, v1.IPv6Protocol} {
		epA, okA := endpointFor(a, family, nodeReady)
		epB, okB := endpointFor(b, family, nodeReady)
		if okA != okB || (okA && !sameEndpoint(epA, epB)) {
			return false
		}
	}
	return true
}

func (c *Controller) forgetService(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if svc, ok := obj.(*v1.Service); ok {
		c.forgetSelector(types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name})
		c.sliceTracker.DeleteService(svc.Namespace, svc.Name)
	}
}

func (c *Controller) forgetSelector(key types.NamespacedName) {
	c.mu.Lock()
	delete(c.selectors, key)
	c.mu.Unlock()
}

// selectorFor returns the Service's parsed MicroVM selector, parsing it only when the
// annotation changed.
func (c *Controller) selectorFor(svc *v1.Service) (labels.Selector, error) {
	key := types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}
	raw := svc.Annotations[computev1alpha1.MicroVMSelectorAnnotation]
	c.mu.Lock()
	defer c.mu.Unlock()
	if p, ok := c.selectors[key]; ok && p.raw == raw {
		return p.selector, p.err
	}
	selector, err := labels.Parse(raw)
	c.selectors[key] = parsedSelector{raw: raw, selector: selector, err: err}
	return selector, err
}

func (c *Controller) nodeReady(name string) bool {
	node, err := c.nodeLister.Get(name)
	return err == nil && nodeIsReady(node)
}

func nodeIsReady(node *v1.Node) bool {
	for _, cond := range node.Status.Conditions {
		if cond.Type == v1.NodeReady {
			return cond.Status == v1.ConditionTrue
		}
	}
	return false
}

func (c *Controller) onSliceAdd(obj any) {
	slice, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		return
	}
	if slice.UID != "" && slice.Generation > 0 && !c.sliceTracker.ShouldSync(slice) {
		return
	}
	c.enqueueSliceService(slice)
}

func (c *Controller) onSliceUpdate(oldObj, obj any) {
	oldSlice, ok1 := oldObj.(*discoveryv1.EndpointSlice)
	slice, ok2 := obj.(*discoveryv1.EndpointSlice)
	if !ok1 || !ok2 {
		c.enqueueSliceService(obj)
		return
	}
	// Generation does not change on label-only edits.
	if slice.UID != "" && slice.Generation > 0 && maps.Equal(oldSlice.Labels, slice.Labels) && !c.sliceTracker.ShouldSync(slice) {
		return
	}
	c.enqueueSliceService(slice)
}

func (c *Controller) onSliceDelete(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	slice, ok := obj.(*discoveryv1.EndpointSlice)
	if !ok {
		return
	}
	if slice.UID != "" && slice.Generation > 0 && c.sliceTracker.Has(slice) && c.sliceTracker.HandleDeletion(slice) {
		return
	}
	c.enqueueSliceService(slice)
}

func (c *Controller) enqueueSliceService(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if slice, ok := obj.(*discoveryv1.EndpointSlice); ok && slice.Labels[discoveryv1.LabelServiceName] != "" {
		c.queue.Add(types.NamespacedName{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]})
	}
}

