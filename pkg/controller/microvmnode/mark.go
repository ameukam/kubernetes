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
	"slices"
	"sync"
	"sync/atomic"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/kubernetes/pkg/controller"
)

// markNotReady sets the Ready condition of the node's ready MicroVMs to False.
func (c *Controller) markNotReady(ctx context.Context, nodeName string) error {
	objs, err := c.microVMs.ByIndex(controller.MicroVMNodeNameKeyIndex, nodeName)
	if err != nil || len(objs) == 0 {
		return nil
	}
	type readyVM struct {
		vm      *computev1alpha1.MicroVM
		condIdx int
	}
	ready := make([]readyVM, 0, len(objs))
	for _, obj := range objs {
		vm, ok := obj.(*computev1alpha1.MicroVM)
		if !ok {
			continue
		}
		for i := range vm.Status.Conditions {
			if vm.Status.Conditions[i].Type == computev1alpha1.MicroVMConditionReady {
				if vm.Status.Conditions[i].Status == metav1.ConditionTrue {
					ready = append(ready, readyVM{vm: vm, condIdx: i})
				}
				break
			}
		}
	}
	if len(ready) == 0 {
		return nil
	}
	msg := fmt.Sprintf("node %s is not ready", nodeName)
	now := metav1.NewTime(c.clock.Now())
	errs := make([]error, len(ready))
	computeClient := c.client.ComputeV1alpha1()
	firstNS := ready[0].vm.Namespace
	firstClient := computeClient.MicroVMs(firstNS)
	parallelFor(ctx, maxConcurrentRequests, len(ready), func(i int) {
		item := ready[i]
		vm := *item.vm
		vm.Status.Conditions = slices.Clone(item.vm.Status.Conditions)
		cond := &vm.Status.Conditions[item.condIdx]
		cond.Status = metav1.ConditionFalse
		cond.Reason = ReasonNodeNotReady
		cond.Message = msg
		cond.LastTransitionTime = now
		cli := firstClient
		if vm.Namespace != firstNS {
			cli = computeClient.MicroVMs(vm.Namespace)
		}
		// Update rather than patch: a conflict means the node wrote status meanwhile,
		// and the node is checked again.
		if _, err := cli.UpdateStatus(ctx, &vm, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs[i] = fmt.Errorf("mark %s/%s not ready: %w", vm.Namespace, vm.Name, err)
		}
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.Join(errs...)
}


func parallelFor(ctx context.Context, maxWorkers, n int, fn func(int)) {
	if n <= 0 {
		return
	}
	if n == 1 || maxWorkers <= 1 {
		for i := range n {
			if ctx.Err() != nil {
				return
			}
			fn(i)
		}
		return
	}
	workers := min(maxWorkers, n)
	var next atomic.Int64
	run := func() {
		defer utilruntime.HandleCrashWithContext(ctx)
		for {
			if ctx.Err() != nil {
				return
			}
			i := int(next.Add(1) - 1)
			if i >= n {
				return
			}
			fn(i)
		}
	}
	var wg sync.WaitGroup
	for range workers - 1 {
		wg.Go(run)
	}
	run()
	wg.Wait()
}

