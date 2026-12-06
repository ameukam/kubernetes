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
	"sync/atomic"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
)

func (c *Controller) slicesForService(key types.NamespacedName) ([]*discoveryv1.EndpointSlice, error) {
	objs, err := c.slices.ByIndex(sliceServiceIndex, key.Namespace+"/"+key.Name)
	if err != nil {
		return nil, err
	}
	out := make([]*discoveryv1.EndpointSlice, 0, len(objs))
	for _, obj := range objs {
		if slice, ok := obj.(*discoveryv1.EndpointSlice); ok {
			out = append(out, slice)
		}
	}
	return out, nil
}

func (c *Controller) sync(ctx context.Context, key types.NamespacedName) error {
	existing, err := c.slicesForService(key)
	if err != nil {
		return err
	}
	svc, err := c.serviceLister.Services(key.Namespace).Get(key.Name)
	if apierrors.IsNotFound(err) {
		c.sliceTracker.DeleteService(key.Namespace, key.Name)
		return nil // the garbage collector deletes the slices
	}
	if err != nil {
		return err
	}
	if c.sliceTracker.StaleSlices(svc, existing) {
		return errStaleCache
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
	nodeReadyCache := make(map[string]bool, 4)
	nodeReady := func(name string) bool {
		if ready, ok := nodeReadyCache[name]; ok {
			return ready
		}
		ready := c.nodeReady(name)
		nodeReadyCache[name] = ready
		return ready
	}
	if err := c.apply(ctx, planSlices(svc, vms, existing, nodeReady)); err != nil {
		if !errors.Is(err, errStaleCache) {
			c.recorder.Eventf(svc, v1.EventTypeWarning, "FailedToUpdateEndpointSlices", "Error updating the MicroVM EndpointSlices: %v", err)
		}
		return err
	}
	return nil
}


// apply makes the planned writes. A conflict or an existing slice means the plan was
// made from a cache that had not seen an earlier write yet.
func (c *Controller) apply(ctx context.Context, plan slicePlan) error {
	nCreate, nUpdate, nDelete := len(plan.create), len(plan.update), len(plan.delete)
	total := nCreate + nUpdate + nDelete
	if total == 0 {
		return nil
	}
	errs := make([]error, total)
	var stale atomic.Bool
	do := func(i int) {
		select {
		case c.writeSem <- struct{}{}:
			defer func() { <-c.writeSem }()
		case <-ctx.Done():
			return
		}
		var (
			what  string
			slice *discoveryv1.EndpointSlice
			err   error
		)
		switch {
		case i < nCreate:
			what, slice = "create", plan.create[i]
			var created *discoveryv1.EndpointSlice
			created, err = c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Create(ctx, slice, metav1.CreateOptions{})
			if err == nil && created != nil && created.UID != "" && created.Generation > 0 {
				c.sliceTracker.Update(created)
			}
		case i < nCreate+nUpdate:
			what, slice = "update", plan.update[i-nCreate]
			var updated *discoveryv1.EndpointSlice
			updated, err = c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Update(ctx, slice, metav1.UpdateOptions{})
			if err == nil && updated != nil && updated.UID != "" && updated.Generation > 0 {
				c.sliceTracker.Update(updated)
			}
		default:
			what, slice = "delete", plan.delete[i-nCreate-nUpdate]
			err = c.client.DiscoveryV1().EndpointSlices(slice.Namespace).Delete(ctx, slice.Name, metav1.DeleteOptions{
				Preconditions: &metav1.Preconditions{UID: &slice.UID},
			})
			if err == nil && slice.UID != "" && slice.Generation > 0 {
				c.sliceTracker.ExpectDeletion(slice)
			}
		}
		switch {
		case err == nil, apierrors.IsNotFound(err) && what == "delete":
		case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err), apierrors.IsNotFound(err):
			stale.Store(true)
		default:
			errs[i] = fmt.Errorf("%s EndpointSlice %s/%s: %w", what, slice.Namespace, slice.Name, err)
		}
	}
	if total == 1 {
		do(0)
	} else {
		workqueue.ParallelizeUntil(ctx, maxConcurrentRequests, total, do)
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if stale.Load() {
		return errStaleCache
	}
	return nil
}

