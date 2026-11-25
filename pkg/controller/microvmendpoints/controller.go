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
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	computev1alpha1informers "k8s.io/client-go/informers/compute/v1alpha1"
	corev1informers "k8s.io/client-go/informers/core/v1"
	discoveryv1informers "k8s.io/client-go/informers/discovery/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	computev1alpha1listers "k8s.io/client-go/listers/compute/v1alpha1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/controller"
	"k8s.io/utils/ptr"
)

const (
	// ManagedBy is the endpointslice.kubernetes.io/managed-by label value of the
	// EndpointSlices this controller writes.
	ManagedBy = "microvm-endpoints.compute.k8s.io"
	// maxEndpointsPerSlice matches the EndpointSlice controller's default.
	maxEndpointsPerSlice = 100
	// optedInIndex indexes Services that select MicroVMs by namespace.
	optedInIndex = "microvmSelector"
)

var serviceGVK = v1.SchemeGroupVersion.WithKind("Service")

// errStaleCache means a write was refused because the slice cache had not caught up
// with an earlier write. The sync is retried without reporting it.
var errStaleCache = errors.New("the EndpointSlice cache is behind")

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
	sliceLister   discoveryv1listers.EndpointSliceLister
	synced        []cache.InformerSynced
	queue         workqueue.TypedRateLimitingInterface[types.NamespacedName]
	broadcaster   record.EventBroadcaster
	recorder      record.EventRecorder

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

// New returns a controller.
func New(client kubernetes.Interface, services corev1informers.ServiceInformer, microVMs computev1alpha1informers.MicroVMInformer, endpointSlices discoveryv1informers.EndpointSliceInformer, nodes corev1informers.NodeInformer) (*Controller, error) {
	c := &Controller{
		client:        client,
		services:      services.Informer().GetIndexer(),
		serviceLister: services.Lister(),
		microVMs:      microVMs.Informer().GetIndexer(),
		microVMLister: microVMs.Lister(),
		nodeLister:    nodes.Lister(),
		sliceLister:   endpointSlices.Lister(),
		synced: []cache.InformerSynced{
			services.Informer().HasSynced, microVMs.Informer().HasSynced,
			endpointSlices.Informer().HasSynced, nodes.Informer().HasSynced,
		},
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[types.NamespacedName](),
			workqueue.TypedRateLimitingQueueConfig[types.NamespacedName]{Name: "microvm_endpoints"},
		),
		selectors:   map[types.NamespacedName]parsedSelector{},
		broadcaster: record.NewBroadcaster(),
	}
	c.recorder = c.broadcaster.NewRecorder(scheme.Scheme, v1.EventSource{Component: "microvm-endpoints-controller"})
	if err := controller.AddMicroVMNodeNameIndexer(microVMs.Informer()); err != nil {
		return nil, err
	}
	if err := services.Informer().AddIndexers(cache.Indexers{optedInIndex: func(obj any) ([]string, error) {
		if svc, ok := obj.(*v1.Service); ok && optedIn(svc) {
			return []string{svc.Namespace}, nil
		}
		return nil, nil
	}}); err != nil {
		return nil, err
	}
	if _, err := services.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueService,
		UpdateFunc: func(_, obj any) { c.enqueueService(obj) },
		// The garbage collector deletes the slices of a deleted Service.
		DeleteFunc: c.forgetService,
	}); err != nil {
		return nil, err
	}
	if _, err := nodes.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueueServicesOnNode,
		UpdateFunc: func(oldObj, obj any) {
			oldNode, ok1 := oldObj.(*v1.Node)
			node, ok2 := obj.(*v1.Node)
			if ok1 && ok2 && nodeIsReady(oldNode) != nodeIsReady(node) {
				c.enqueueServicesOnNode(obj)
			}
		},
		DeleteFunc: c.enqueueServicesOnNode,
	}); err != nil {
		return nil, err
	}
	if _, err := microVMs.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueServicesOf,
		UpdateFunc: c.updateMicroVM,
		DeleteFunc: c.enqueueServicesOf,
	}); err != nil {
		return nil, err
	}
	// Slices changed or deleted by someone else are written again.
	if _, err := endpointSlices.Informer().AddEventHandler(cache.FilteringResourceEventHandler{
		FilterFunc: func(obj any) bool {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			slice, ok := obj.(*discoveryv1.EndpointSlice)
			return ok && slice.Labels[discoveryv1.LabelManagedBy] == ManagedBy
		},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    c.enqueueSliceService,
			UpdateFunc: func(_, obj any) { c.enqueueSliceService(obj) },
			DeleteFunc: c.enqueueSliceService,
		},
	}); err != nil {
		return nil, err
	}
	return c, nil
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
	if err != nil {
		return
	}
	for _, vm := range vms {
		c.enqueueServicesOf(vm)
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
		if okA != okB || !equality.Semantic.DeepEqual(epA, epB) {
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

func (c *Controller) enqueueSliceService(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if slice, ok := obj.(*discoveryv1.EndpointSlice); ok && slice.Labels[discoveryv1.LabelServiceName] != "" {
		c.queue.Add(types.NamespacedName{Namespace: slice.Namespace, Name: slice.Labels[discoveryv1.LabelServiceName]})
	}
}

// Run processes Services with the given number of workers until ctx is done.
func (c *Controller) Run(ctx context.Context, workers int) {
	defer utilruntime.HandleCrash()
	defer c.queue.ShutDown()
	logger := klog.FromContext(ctx)
	logger.Info("Starting MicroVM endpoints controller")
	defer logger.Info("Shutting down MicroVM endpoints controller")
	c.broadcaster.StartStructuredLogging(3)
	c.broadcaster.StartRecordingToSink(&corev1client.EventSinkImpl{Interface: c.client.CoreV1().Events("")})
	defer c.broadcaster.Shutdown()
	if !cache.WaitForNamedCacheSync("microvm endpoints", ctx.Done(), c.synced...) {
		return
	}
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() { wait.UntilWithContext(ctx, c.runWorker, time.Second) })
	}
	<-ctx.Done()
	c.queue.ShutDown()
	wg.Wait()
}

func (c *Controller) runWorker(ctx context.Context) {
	for c.processNext(ctx) {
	}
}

func (c *Controller) processNext(ctx context.Context) bool {
	key, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(key)
	if err := c.sync(ctx, key); err != nil {
		if !errors.Is(err, errStaleCache) {
			utilruntime.HandleErrorWithContext(ctx, err, "Failed to sync the MicroVM endpoints of a Service", "service", key)
		}
		c.queue.AddRateLimited(key)
		return true
	}
	c.queue.Forget(key)
	return true
}

func (c *Controller) sync(ctx context.Context, key types.NamespacedName) error {
	existing, err := c.sliceLister.EndpointSlices(key.Namespace).List(labels.SelectorFromSet(labels.Set{
		discoveryv1.LabelServiceName: key.Name,
		discoveryv1.LabelManagedBy:   ManagedBy,
	}))
	if err != nil {
		return err
	}
	svc, err := c.serviceLister.Services(key.Namespace).Get(key.Name)
	if apierrors.IsNotFound(err) {
		return nil // the garbage collector deletes the slices
	}
	if err != nil {
		return err
	}
	if !optedIn(svc) {
		c.forgetSelector(key)
		return c.apply(ctx, slicePlan{delete: existing})
	}
	selector, err := c.selectorFor(svc)
	if err != nil {
		// Not retried: the Service must change first, and that requeues it.
		c.recorder.Eventf(svc, v1.EventTypeWarning, "InvalidMicroVMSelector", "Invalid %s annotation, removing the MicroVM endpoints: %v", computev1alpha1.MicroVMSelectorAnnotation, err)
		return c.apply(ctx, slicePlan{delete: existing})
	}
	vms, err := c.microVMLister.MicroVMs(key.Namespace).List(selector)
	if err != nil {
		return err
	}
	if err := c.apply(ctx, planSlices(svc, vms, existing, c.nodeReady)); err != nil {
		if !errors.Is(err, errStaleCache) {
			c.recorder.Eventf(svc, v1.EventTypeWarning, "FailedToUpdateEndpointSlices", "Error updating the MicroVM EndpointSlices: %v", err)
		}
		return err
	}
	return nil
}

// slicePlan holds the writes that bring a Service's slices to the desired state.
type slicePlan struct {
	create, update, delete []*discoveryv1.EndpointSlice
}

// apply makes the planned writes. A conflict or an existing slice means the plan was
// made from a cache that had not seen an earlier write yet.
func (c *Controller) apply(ctx context.Context, plan slicePlan) error {
	var errs []error
	stale := false
	check := func(err error, what string, slice *discoveryv1.EndpointSlice) {
		switch {
		case err == nil, apierrors.IsNotFound(err) && what == "delete":
		case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err), apierrors.IsNotFound(err):
			stale = true
		default:
			errs = append(errs, fmt.Errorf("%s EndpointSlice %s/%s: %w", what, slice.Namespace, slice.Name, err))
		}
	}
	for _, slice := range plan.create {
		_, err := c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Create(ctx, slice, metav1.CreateOptions{})
		check(err, "create", slice)
	}
	for _, slice := range plan.update {
		_, err := c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Update(ctx, slice, metav1.UpdateOptions{})
		check(err, "update", slice)
	}
	for _, slice := range plan.delete {
		err := c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Delete(ctx, slice.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &slice.UID},
		})
		check(err, "delete", slice)
	}
	if len(errs) == 0 && stale {
		return errStaleCache
	}
	return errors.Join(errs...)
}

func sameSlice(a, b *discoveryv1.EndpointSlice) bool {
	return a.AddressType == b.AddressType &&
		equality.Semantic.DeepEqual(a.Labels, b.Labels) &&
		equality.Semantic.DeepEqual(a.OwnerReferences, b.OwnerReferences) &&
		equality.Semantic.DeepEqual(a.Endpoints, b.Endpoints) &&
		equality.Semantic.DeepEqual(a.Ports, b.Ports)
}

// planSlices computes the writes for the Service's slices: per IP family of the
// Service, an endpoint for each of its MicroVMs with an address of that family, at
// most maxEndpointsPerSlice per slice. Endpoints stay in the slice that holds them,
// so that a change only rewrites the slices it touches; new endpoints go first to
// slices that change anyway, then to slices with room, then to new slices. Each
// family keeps at least one slice, empty if it has no endpoints.
func planSlices(svc *v1.Service, vms []*computev1alpha1.MicroVM, existing []*discoveryv1.EndpointSlice, nodeReady func(string) bool) slicePlan {
	sliceLabels := map[string]string{}
	for k, v := range svc.Labels {
		sliceLabels[k] = v
	}
	sliceLabels[discoveryv1.LabelServiceName] = svc.Name
	sliceLabels[discoveryv1.LabelManagedBy] = ManagedBy
	if svc.Spec.ClusterIP == v1.ClusterIPNone {
		sliceLabels[v1.IsHeadlessService] = ""
	} else {
		delete(sliceLabels, v1.IsHeadlessService)
	}
	ports := slicePorts(svc)
	owners := []metav1.OwnerReference{*metav1.NewControllerRef(svc, serviceGVK)}
	families := svc.Spec.IPFamilies
	if len(families) == 0 {
		families = []v1.IPFamily{v1.IPv4Protocol}
	}

	byType := map[discoveryv1.AddressType][]*discoveryv1.EndpointSlice{}
	used := sets.New[string]()
	for _, slice := range existing {
		byType[slice.AddressType] = append(byType[slice.AddressType], slice)
		used.Insert(slice.Name)
	}
	var plan slicePlan
	for _, family := range families {
		addressType := discoveryv1.AddressType(family)
		want := map[types.UID]discoveryv1.Endpoint{}
		for _, vm := range vms {
			if ep, ok := endpointFor(vm, family, nodeReady(vm.Spec.NodeName)); ok {
				want[vm.UID] = ep
			}
		}
		have := byType[addressType]
		delete(byType, addressType)
		slices.SortFunc(have, func(a, b *discoveryv1.EndpointSlice) int { return strings.Compare(a.Name, b.Name) })

		type slot struct {
			have      *discoveryv1.EndpointSlice
			name      string
			endpoints []discoveryv1.Endpoint
		}
		build := func(sl *slot) *discoveryv1.EndpointSlice {
			endpoints := slices.Clone(sl.endpoints)
			sortEndpoints(endpoints)
			return &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: sl.name, Namespace: svc.Namespace,
					Labels: maps.Clone(sliceLabels), OwnerReferences: owners,
				},
				AddressType: addressType,
				Endpoints:   endpoints,
				Ports:       ports,
			}
		}
		var slots []*slot
		placed := sets.New[types.UID]()
		for _, slice := range have {
			sl := &slot{have: slice, name: slice.Name}
			for _, ep := range slice.Endpoints {
				if ep.TargetRef == nil || placed.Has(ep.TargetRef.UID) {
					continue
				}
				if w, ok := want[ep.TargetRef.UID]; ok {
					placed.Insert(ep.TargetRef.UID)
					sl.endpoints = append(sl.endpoints, w)
				}
			}
			slots = append(slots, sl)
		}
		var added []discoveryv1.Endpoint
		for uid, ep := range want {
			if !placed.Has(uid) {
				added = append(added, ep)
			}
		}
		sortEndpoints(added)
		fill := func(sl *slot) {
			n := min(maxEndpointsPerSlice-len(sl.endpoints), len(added))
			if n > 0 {
				sl.endpoints = append(sl.endpoints, added[:n]...)
				added = added[n:]
			}
		}
		for _, sl := range slots {
			if !sameSlice(sl.have, build(sl)) {
				fill(sl)
			}
		}
		for _, sl := range slots {
			fill(sl)
		}
		for i := 0; len(added) > 0 || len(slots) == 0; i++ {
			name := fmt.Sprintf("%s-microvm-%s-%d", svc.Name, strings.ToLower(string(family)), i)
			if used.Has(name) {
				continue
			}
			used.Insert(name)
			sl := &slot{name: name}
			fill(sl)
			slots = append(slots, sl)
		}

		keepEmpty := !slices.ContainsFunc(slots, func(sl *slot) bool { return len(sl.endpoints) > 0 })
		for _, sl := range slots {
			slice := build(sl)
			switch {
			case len(sl.endpoints) == 0 && !keepEmpty:
				if sl.have != nil {
					plan.delete = append(plan.delete, sl.have)
				}
				continue
			case sl.have == nil:
				plan.create = append(plan.create, slice)
			case !sameSlice(sl.have, slice):
				update := sl.have.DeepCopy()
				update.Labels, update.OwnerReferences = slice.Labels, slice.OwnerReferences
				update.AddressType, update.Endpoints, update.Ports = slice.AddressType, slice.Endpoints, slice.Ports
				plan.update = append(plan.update, update)
			}
			keepEmpty = false
		}
	}
	// Slices of families the Service no longer has.
	for _, rest := range byType {
		plan.delete = append(plan.delete, rest...)
	}
	return plan
}

func sortEndpoints(endpoints []discoveryv1.Endpoint) {
	slices.SortFunc(endpoints, func(a, b discoveryv1.Endpoint) int {
		return strings.Compare(a.TargetRef.Name, b.TargetRef.Name)
	})
}

// endpointFor returns the MicroVM's endpoint for one IP family, if it has an address
// of that family and has not failed.
func endpointFor(vm *computev1alpha1.MicroVM, family v1.IPFamily, nodeReady bool) (discoveryv1.Endpoint, bool) {
	if vm.Status.Phase == computev1alpha1.MicroVMFailed {
		return discoveryv1.Endpoint{}, false
	}
	for _, a := range vm.Status.Addresses {
		ip, err := netip.ParseAddr(a.IP)
		if err != nil || ip.Is4() != (family == v1.IPv4Protocol) {
			continue
		}
		serving := nodeReady && meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
		terminating := vm.DeletionTimestamp != nil
		ep := discoveryv1.Endpoint{
			Addresses: []string{a.IP},
			Conditions: discoveryv1.EndpointConditions{
				Ready:       ptr.To(serving && !terminating),
				Serving:     ptr.To(serving),
				Terminating: ptr.To(terminating),
			},
			TargetRef: &v1.ObjectReference{
				APIVersion: computev1alpha1.SchemeGroupVersion.String(),
				Kind:       "MicroVM",
				Namespace:  vm.Namespace,
				Name:       vm.Name,
				UID:        vm.UID,
			},
		}
		if vm.Spec.NodeName != "" {
			ep.NodeName = ptr.To(vm.Spec.NodeName)
		}
		return ep, true
	}
	return discoveryv1.Endpoint{}, false
}

// slicePorts maps Service ports to endpoint ports. Named target ports are skipped,
// since a MicroVM has no named ports.
func slicePorts(svc *v1.Service) []discoveryv1.EndpointPort {
	ports := []discoveryv1.EndpointPort{}
	for _, p := range svc.Spec.Ports {
		target := p.Port
		switch {
		case p.TargetPort.Type == intstr.String:
			continue
		case p.TargetPort.IntVal > 0:
			target = p.TargetPort.IntVal
		}
		ports = append(ports, discoveryv1.EndpointPort{
			Name:        ptr.To(p.Name),
			Protocol:    ptr.To(p.Protocol),
			Port:        ptr.To(target),
			AppProtocol: p.AppProtocol,
		})
	}
	return ports
}
