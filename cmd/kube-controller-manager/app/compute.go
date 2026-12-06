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

package app

import (
	"context"
	"time"

	"k8s.io/component-base/featuregate"
	"k8s.io/kubernetes/cmd/kube-controller-manager/names"
	"k8s.io/kubernetes/pkg/controller/microvmendpoints"
	"k8s.io/kubernetes/pkg/controller/microvmnode"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/clock"
)

const (
	// microVMNodeWorkers is fixed while MicroVMs are alpha rather than a new
	// component-config field; each worker handles one node at a time.
	microVMNodeWorkers = 5
	// microVMNodeQuarantine matches the pod garbage collector's wait before it treats
	// a node as deleted.
	microVMNodeQuarantine = 40 * time.Second
	// microVMEndpointsWorkers is fixed for the same reason; each worker handles one
	// Service at a time.
	microVMEndpointsWorkers = 5
)

func newMicroVMNodeControllerDescriptor() *ControllerDescriptor {
	return &ControllerDescriptor{
		name:                 names.MicroVMNodeController,
		constructor:          newMicroVMNodeController,
		requiredFeatureGates: []featuregate.Feature{features.MicroVM},
	}
}

func newMicroVMNodeController(ctx context.Context, controllerContext ControllerContext, controllerName string) (Controller, error) {
	client, err := controllerContext.NewClient(names.MicroVMNodeController)
	if err != nil {
		return nil, err
	}
	controller, err := microvmnode.New(
		client,
		controllerContext.InformerFactory.Core().V1().Nodes(),
		controllerContext.InformerFactory.Compute().V1alpha1().MicroVMs(),
		microVMNodeQuarantine,
		clock.RealClock{},
	)
	if err != nil {
		return nil, err
	}
	return newControllerLoop(func(ctx context.Context) {
		controller.Run(ctx, microVMNodeWorkers)
	}, controllerName), nil
}

func newMicroVMEndpointsControllerDescriptor() *ControllerDescriptor {
	return &ControllerDescriptor{
		name:                 names.MicroVMEndpointsController,
		constructor:          newMicroVMEndpointsController,
		requiredFeatureGates: []featuregate.Feature{features.MicroVM},
	}
}

func newMicroVMEndpointsController(ctx context.Context, controllerContext ControllerContext, controllerName string) (Controller, error) {
	client, err := controllerContext.NewClient(names.MicroVMEndpointsController)
	if err != nil {
		return nil, err
	}
	controller, err := microvmendpoints.New(
		client,
		controllerContext.InformerFactory.Core().V1().Services(),
		controllerContext.InformerFactory.Compute().V1alpha1().MicroVMs(),
		controllerContext.InformerFactory.Discovery().V1().EndpointSlices(),
		controllerContext.InformerFactory.Core().V1().Nodes(),
	)
	if err != nil {
		return nil, err
	}
	return newControllerLoop(func(ctx context.Context) {
		controller.Run(ctx, microVMEndpointsWorkers)
	}, controllerName), nil
}
