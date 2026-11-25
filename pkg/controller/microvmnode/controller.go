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

// Package microvmnode reacts to the nodes that MicroVMs are bound to: it marks the
// MicroVMs of a node that is not ready as not ready, and deletes the MicroVMs of a
// node that no longer exists.
package microvmnode

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	computev1alpha1informers "k8s.io/client-go/informers/compute/v1alpha1"
	corev1informers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/controller"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
)

// ReasonNodeNotReady is the reason of the Ready condition that the controller sets
// to False on the MicroVMs of a node that is not ready.
const ReasonNodeNotReady = "NodeNotReady"

// Controller works per node. When a node's kubelet stops reporting, its Ready
// condition turning Unknown, it sets the Ready condition of the node's ready MicroVMs
// to False, once per transition, so that their status shows it. A node that reports
// itself not ready still has a kubelet that keeps its MicroVMs' status, which would
// only undo each mark. When a node has been missing for the quarantine period and the
// API server confirms it is gone, its MicroVMs are deleted at once, since no node is
// left to stop their guests and confirm the deletion. MicroVMs are never deleted
// because their node is only unreachable: the guest may still run, and nothing would
// replace it.
type Controller struct {
	client         kubernetes.Interface
	nodeLister     corev1listers.NodeLister
	nodesSynced    cache.InformerSynced
	microVMs       cache.Indexer
	microVMsSynced cache.InformerSynced
	queue          workqueue.TypedRateLimitingInterface[string]
	clock          clock.Clock
	quarantine     time.Duration

	mu           sync.Mutex
	missingSince map[string]time.Time
	// markedFor holds, per node that is not ready, the transition time of its Ready
	// condition that its MicroVMs were marked for.
	markedFor map[string]metav1.Time
}

// New returns a controller. quarantine is how long a node must be missing before its
// MicroVMs are deleted, so that MicroVMs bound to a node that is still registering survive.
func New(client kubernetes.Interface, nodes corev1informers.NodeInformer, microVMs computev1alpha1informers.MicroVMInformer, quarantine time.Duration, clk clock.WithTicker) (*Controller, error) {
	c := &Controller{
		client:         client,
		nodeLister:     nodes.Lister(),
		nodesSynced:    nodes.Informer().HasSynced,
		microVMs:       microVMs.Informer().GetIndexer(),
		microVMsSynced: microVMs.Informer().HasSynced,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](),
			workqueue.TypedRateLimitingQueueConfig[string]{Name: "microvm_node", Clock: clk},
		),
		clock:        clk,
		quarantine:   quarantine,
		missingSince: map[string]time.Time{},
		markedFor:    map[string]metav1.Time{},
	}
	if err := controller.AddMicroVMNodeNameIndexer(microVMs.Informer()); err != nil {
		return nil, err
	}
	if _, err := nodes.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueueNode,
		UpdateFunc: func(oldObj, obj any) {
			oldNode, ok1 := oldObj.(*v1.Node)
			node, ok2 := obj.(*v1.Node)
			if ok1 && ok2 && readinessChanged(oldNode, node) {
				c.enqueueNode(obj)
			}
		},
		DeleteFunc: c.enqueueNode,
	}); err != nil {
		return nil, err
	}
	// A MicroVM can be bound to a node that is already not ready or gone.
	if _, err := microVMs.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueueMicroVM,
		UpdateFunc: func(_, obj any) { c.enqueueMicroVM(obj) },
	}); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Controller) enqueueNode(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	if node, ok := obj.(*v1.Node); ok {
		c.queue.Add(node.Name)
	}
}

func (c *Controller) enqueueMicroVM(obj any) {
	if vm, ok := obj.(*computev1alpha1.MicroVM); ok && vm.Spec.NodeName != "" {
		c.queue.Add(vm.Spec.NodeName)
	}
}

// Run processes nodes with the given number of workers until ctx is done.
func (c *Controller) Run(ctx context.Context, workers int) {
	defer utilruntime.HandleCrash()
	defer c.queue.ShutDown()
	logger := klog.FromContext(ctx)
	logger.Info("Starting MicroVM node controller")
	defer logger.Info("Shutting down MicroVM node controller")
	if !cache.WaitForNamedCacheSync("microvm node", ctx.Done(), c.nodesSynced, c.microVMsSynced) {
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
	nodeName, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(nodeName)
	if err := c.sync(ctx, nodeName); err != nil {
		utilruntime.HandleErrorWithContext(ctx, err, "Failed to sync the MicroVMs of a node", "node", nodeName)
		c.queue.AddRateLimited(nodeName)
		return true
	}
	c.queue.Forget(nodeName)
	return true
}

func (c *Controller) sync(ctx context.Context, nodeName string) error {
	node, err := c.nodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		c.setMarked(nodeName, nil)
		return c.syncMissingNode(ctx, nodeName)
	}
	if err != nil {
		return err
	}
	c.clearMissing(nodeName)
	cond := readyCondition(node)
	if cond != nil && cond.Status != v1.ConditionUnknown {
		c.setMarked(nodeName, nil)
		return nil
	}
	// Marking once per transition, as the node lifecycle controller does for Pods,
	// keeps the controller from repeating itself when MicroVMs change.
	var since metav1.Time
	if cond != nil {
		since = cond.LastTransitionTime
	}
	if c.marked(nodeName, since) {
		return nil
	}
	if err := c.markNotReady(ctx, nodeName); err != nil {
		return err
	}
	c.setMarked(nodeName, &since)
	return nil
}

// markNotReady sets the Ready condition of the node's ready MicroVMs to False.
func (c *Controller) markNotReady(ctx context.Context, nodeName string) error {
	var errs []error
	for _, vm := range c.microVMsOn(nodeName) {
		ready := meta.FindStatusCondition(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
		if ready == nil || ready.Status != metav1.ConditionTrue {
			continue
		}
		vm = vm.DeepCopy()
		meta.SetStatusCondition(&vm.Status.Conditions, metav1.Condition{
			Type:               computev1alpha1.MicroVMConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             ReasonNodeNotReady,
			Message:            fmt.Sprintf("node %s is not ready", nodeName),
			ObservedGeneration: ready.ObservedGeneration,
			LastTransitionTime: metav1.NewTime(c.clock.Now()),
		})
		// Update rather than patch: a conflict means the node wrote status meanwhile,
		// and the node is checked again.
		if _, err := c.client.ComputeV1alpha1().MicroVMs(vm.Namespace).UpdateStatus(ctx, vm, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("mark %s/%s not ready: %w", vm.Namespace, vm.Name, err))
		}
	}
	return errors.Join(errs...)
}

// syncMissingNode deletes the MicroVMs of a node that has been missing for the
// quarantine period, once the API server confirms the node does not exist.
func (c *Controller) syncMissingNode(ctx context.Context, nodeName string) error {
	vms := c.microVMsOn(nodeName)
	if len(vms) == 0 {
		c.clearMissing(nodeName)
		return nil
	}
	if left := c.quarantineLeft(nodeName); left > 0 {
		c.queue.AddAfter(nodeName, left)
		return nil
	}
	if _, err := c.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{}); err == nil {
		c.clearMissing(nodeName) // the informer has not seen it yet
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	var errs []error
	for _, vm := range vms {
		err := c.client.ComputeV1alpha1().MicroVMs(vm.Namespace).Delete(ctx, vm.Name, metav1.DeleteOptions{
			GracePeriodSeconds: ptr.To[int64](0),
			Preconditions:      &metav1.Preconditions{UID: &vm.UID},
		})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			errs = append(errs, fmt.Errorf("delete %s/%s: %w", vm.Namespace, vm.Name, err))
		}
	}
	if len(errs) == 0 {
		klog.FromContext(ctx).Info("Deleted the MicroVMs of a missing node", "node", nodeName, "count", len(vms))
		c.clearMissing(nodeName)
	}
	return errors.Join(errs...)
}

func (c *Controller) microVMsOn(nodeName string) []*computev1alpha1.MicroVM {
	objs, err := c.microVMs.ByIndex(controller.MicroVMNodeNameKeyIndex, nodeName)
	if err != nil {
		return nil
	}
	vms := make([]*computev1alpha1.MicroVM, 0, len(objs))
	for _, obj := range objs {
		if vm, ok := obj.(*computev1alpha1.MicroVM); ok {
			vms = append(vms, vm)
		}
	}
	return vms
}

// quarantineLeft records when a node was first found missing and returns how much
// of the quarantine period remains.
func (c *Controller) quarantineLeft(nodeName string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	since, ok := c.missingSince[nodeName]
	if !ok {
		c.missingSince[nodeName] = now
		since = now
	}
	return c.quarantine - now.Sub(since)
}

func (c *Controller) clearMissing(nodeName string) {
	c.mu.Lock()
	delete(c.missingSince, nodeName)
	c.mu.Unlock()
}

// marked reports whether the node's MicroVMs were marked not ready for the
// transition of its Ready condition at since.
func (c *Controller) marked(nodeName string, since metav1.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, ok := c.markedFor[nodeName]
	return ok && at.Equal(&since)
}

// setMarked records the transition that the node's MicroVMs were marked for, or
// forgets the node when since is nil.
func (c *Controller) setMarked(nodeName string, since *metav1.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if since == nil {
		delete(c.markedFor, nodeName)
		return
	}
	c.markedFor[nodeName] = *since
}

func readyCondition(node *v1.Node) *v1.NodeCondition {
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == v1.NodeReady {
			return &node.Status.Conditions[i]
		}
	}
	return nil
}

// readinessChanged reports whether the node's Ready condition changed status or had
// a new transition, such as from False to Unknown. Heartbeats alone change neither.
func readinessChanged(old, cur *v1.Node) bool {
	o, c := readyCondition(old), readyCondition(cur)
	if o == nil || c == nil {
		return (o == nil) != (c == nil)
	}
	return o.Status != c.Status || !o.LastTransitionTime.Equal(&c.LastTransitionTime)
}
