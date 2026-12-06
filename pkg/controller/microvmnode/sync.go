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

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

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
	gracePeriod := int64(0)
	errs := make([]error, len(vms))
	computeClient := c.client.ComputeV1alpha1()
	firstNS := vms[0].Namespace
	firstClient := computeClient.MicroVMs(firstNS)
	parallelFor(ctx, maxConcurrentRequests, len(vms), func(i int) {
		vm := vms[i]
		cli := firstClient
		if vm.Namespace != firstNS {
			cli = computeClient.MicroVMs(vm.Namespace)
		}
		err := cli.Delete(ctx, vm.Name, metav1.DeleteOptions{
			GracePeriodSeconds: &gracePeriod,
			Preconditions:      &metav1.Preconditions{UID: &vm.UID},
		})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			errs[i] = fmt.Errorf("delete %s/%s: %w", vm.Namespace, vm.Name, err)
		}
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	err := errors.Join(errs...)
	if err == nil {
		klog.FromContext(ctx).Info("Deleted the MicroVMs of a missing node", "node", nodeName, "count", len(vms))
		c.clearMissing(nodeName)
	}
	return err
}

