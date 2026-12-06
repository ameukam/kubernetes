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
	"errors"
	"maps"
	"net/netip"
	"slices"
	"strings"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

const (
	// ManagedBy is the endpointslice.kubernetes.io/managed-by label value of the
	// EndpointSlices this controller writes.
	ManagedBy = "microvm-endpoints.compute.k8s.io"
	// maxEndpointsPerSlice matches the EndpointSlice controller's default.
	maxEndpointsPerSlice = 100
	// maxConcurrentRequests bounds controller-wide in-flight EndpointSlice API
	// writes so bursty large-Service syncs stay smooth without stalling watches.
	maxConcurrentRequests = 10
	// optedInIndex indexes Services that select MicroVMs by namespace.
	optedInIndex = "microvmSelector"
	// sliceServiceIndex indexes managed EndpointSlices by namespace/serviceName.
	sliceServiceIndex = "microvmSliceService"
)

var (
	serviceGVK = v1.SchemeGroupVersion.WithKind("Service")
	boolTrue   = true
	boolFalse  = false
)

func boolPtr(v bool) *bool {
	if v {
		return &boolTrue
	}
	return &boolFalse
}

// errStaleCache means a write was refused because the slice cache had not caught up
// with an earlier write. The sync is retried without reporting it.
var errStaleCache = errors.New("the EndpointSlice cache is behind")


func sameSlice(a, b *discoveryv1.EndpointSlice) bool {
	return a.AddressType == b.AddressType &&
		maps.Equal(a.Labels, b.Labels) &&
		slices.EqualFunc(a.OwnerReferences, b.OwnerReferences, sameOwnerRef) &&
		slices.EqualFunc(a.Ports, b.Ports, samePort) &&
		slices.EqualFunc(a.Endpoints, b.Endpoints, sameEndpoint)
}

func sameOwnerRef(a, b metav1.OwnerReference) bool {
	return a.APIVersion == b.APIVersion &&
		a.Kind == b.Kind &&
		a.Name == b.Name &&
		a.UID == b.UID &&
		ptr.Equal(a.Controller, b.Controller) &&
		ptr.Equal(a.BlockOwnerDeletion, b.BlockOwnerDeletion)
}

func samePort(a, b discoveryv1.EndpointPort) bool {
	return ptr.Equal(a.Name, b.Name) &&
		ptr.Equal(a.Protocol, b.Protocol) &&
		ptr.Equal(a.Port, b.Port) &&
		ptr.Equal(a.AppProtocol, b.AppProtocol)
}

func sameEndpoint(a, b discoveryv1.Endpoint) bool {
	return slices.Equal(a.Addresses, b.Addresses) &&
		ptr.Equal(a.Conditions.Ready, b.Conditions.Ready) &&
		ptr.Equal(a.Conditions.Serving, b.Conditions.Serving) &&
		ptr.Equal(a.Conditions.Terminating, b.Conditions.Terminating) &&
		ptr.Equal(a.Hostname, b.Hostname) &&
		ptr.Equal(a.TargetRef, b.TargetRef) &&
		maps.Equal(a.DeprecatedTopology, b.DeprecatedTopology) &&
		ptr.Equal(a.NodeName, b.NodeName) &&
		ptr.Equal(a.Zone, b.Zone) &&
		sameEndpointHints(a.Hints, b.Hints)
}

func sameEndpointHints(a, b *discoveryv1.EndpointHints) bool {
	if a == nil || b == nil {
		return a == b
	}
	return slices.Equal(a.ForZones, b.ForZones) && slices.Equal(a.ForNodes, b.ForNodes)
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
