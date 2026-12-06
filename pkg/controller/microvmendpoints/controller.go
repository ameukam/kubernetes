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
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	computev1alpha1informers "k8s.io/client-go/informers/compute/v1alpha1"
	corev1informers "k8s.io/client-go/informers/core/v1"
	discoveryv1informers "k8s.io/client-go/informers/discovery/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	endpointsliceutil "k8s.io/endpointslice/util"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/controller"
)

// New returns a controller.
func New(client kubernetes.Interface, services corev1informers.ServiceInformer, microVMs computev1alpha1informers.MicroVMInformer, endpointSlices discoveryv1informers.EndpointSliceInformer, nodes corev1informers.NodeInformer) (*Controller, error) {
	c := &Controller{
		client:        client,
		services:      services.Informer().GetIndexer(),
		serviceLister: services.Lister(),
		microVMs:      microVMs.Informer().GetIndexer(),
		microVMLister: microVMs.Lister(),
		nodeLister:    nodes.Lister(),
		slices:        endpointSlices.Informer().GetIndexer(),
		sliceLister:   endpointSlices.Lister(),
		synced: []cache.InformerSynced{
			services.Informer().HasSynced, microVMs.Informer().HasSynced,
			endpointSlices.Informer().HasSynced, nodes.Informer().HasSynced,
		},
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[types.NamespacedName](),
			workqueue.TypedRateLimitingQueueConfig[types.NamespacedName]{Name: "microvm_endpoints"},
		),
		selectors:    map[types.NamespacedName]parsedSelector{},
		broadcaster:  record.NewBroadcaster(),
		sliceTracker: endpointsliceutil.NewEndpointSliceTracker(),
		writeSem:     make(chan struct{}, maxConcurrentRequests),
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
	if err := endpointSlices.Informer().AddIndexers(cache.Indexers{sliceServiceIndex: func(obj any) ([]string, error) {
		slice, ok := obj.(*discoveryv1.EndpointSlice)
		if !ok || slice.Labels[discoveryv1.LabelManagedBy] != ManagedBy {
			return nil, nil
		}
		svcName := slice.Labels[discoveryv1.LabelServiceName]
		if svcName == "" {
			return nil, nil
		}
		return []string{slice.Namespace + "/" + svcName}, nil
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
			AddFunc: c.onSliceAdd,
			UpdateFunc: func(oldObj, obj any) {
				c.onSliceUpdate(oldObj, obj)
			},
			DeleteFunc: c.onSliceDelete,
		},
	}); err != nil {
		return nil, err
	}
	return c, nil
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

