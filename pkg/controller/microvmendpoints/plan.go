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
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
)

// slicePlan holds the writes that bring a Service's slices to the desired state.
type slicePlan struct {
	create, update, delete []*discoveryv1.EndpointSlice
}


// planSlices computes the writes for the Service's slices: per IP family of the
// Service, an endpoint for each of its MicroVMs with an address of that family, at
// most maxEndpointsPerSlice per slice. Endpoints stay in the slice that holds them,
// so that a change only rewrites the slices it touches; new endpoints go first to
// slices that change anyway, then to slices with room, then to new slices. Each
// family keeps at least one slice, empty if it has no endpoints.
func planSlices(svc *v1.Service, vms []*computev1alpha1.MicroVM, existing []*discoveryv1.EndpointSlice, nodeReady func(string) bool) slicePlan {
	sliceLabels := make(map[string]string, len(svc.Labels)+3)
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

	wantV4 := slices.Contains(families, v1.IPv4Protocol)
	wantV6 := slices.Contains(families, v1.IPv6Protocol)
	var v4Want, v6Want map[types.UID]discoveryv1.Endpoint
	if wantV4 {
		v4Want = make(map[types.UID]discoveryv1.Endpoint, len(vms))
	}
	if wantV6 {
		v6Want = make(map[types.UID]discoveryv1.Endpoint, len(vms))
	}
	nodeNamePtrs := make(map[string]*string, 4)
	for _, vm := range vms {
		if vm.Status.Phase == computev1alpha1.MicroVMFailed || len(vm.Status.Addresses) == 0 {
			continue
		}
		var v4IP, v6IP string
		for _, a := range vm.Status.Addresses {
			isV6 := strings.ContainsRune(a.IP, ':')
			if !isV6 && wantV4 && v4IP == "" {
				if ip, err := netip.ParseAddr(a.IP); err == nil && ip.Is4() {
					v4IP = a.IP
				}
			} else if isV6 && wantV6 && v6IP == "" {
				if ip, err := netip.ParseAddr(a.IP); err == nil && ip.Is6() {
					v6IP = a.IP
				}
			}
			if (!wantV4 || v4IP != "") && (!wantV6 || v6IP != "") {
				break
			}
		}
		if v4IP == "" && v6IP == "" {
			continue
		}
		serving := nodeReady(vm.Spec.NodeName) && meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
		terminating := vm.DeletionTimestamp != nil
		cond := discoveryv1.EndpointConditions{
			Ready:       boolPtr(serving && !terminating),
			Serving:     boolPtr(serving),
			Terminating: boolPtr(terminating),
		}
		var nodePtr *string
		if vm.Spec.NodeName != "" {
			if p, ok := nodeNamePtrs[vm.Spec.NodeName]; ok {
				nodePtr = p
			} else {
				n := vm.Spec.NodeName
				nodePtr = &n
				nodeNamePtrs[n] = nodePtr
			}
		}
		ref := &v1.ObjectReference{
			APIVersion: computev1alpha1.SchemeGroupVersion.String(),
			Kind:       "MicroVM",
			Namespace:  vm.Namespace,
			Name:       vm.Name,
			UID:        vm.UID,
		}
		if v4IP != "" {
			v4Want[vm.UID] = discoveryv1.Endpoint{
				Addresses:  []string{v4IP},
				Conditions: cond,
				NodeName:   nodePtr,
				TargetRef:  ref,
			}
		}
		if v6IP != "" {
			v6Want[vm.UID] = discoveryv1.Endpoint{
				Addresses:  []string{v6IP},
				Conditions: cond,
				NodeName:   nodePtr,
				TargetRef:  ref,
			}
		}
	}

	byType := make(map[discoveryv1.AddressType][]*discoveryv1.EndpointSlice, len(families))
	used := make(sets.Set[string], len(existing))
	for _, slice := range existing {
		byType[slice.AddressType] = append(byType[slice.AddressType], slice)
		used.Insert(slice.Name)
	}
	var plan slicePlan
	for _, family := range families {
		addressType := discoveryv1.AddressType(family)
		var want map[types.UID]discoveryv1.Endpoint
		if family == v1.IPv4Protocol {
			want = v4Want
		} else if family == v1.IPv6Protocol {
			want = v6Want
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
		slots := make([]*slot, 0, len(have))
		placed := make(sets.Set[types.UID], len(want))
		for _, slice := range have {
			sl := &slot{
				have:      slice,
				name:      slice.Name,
				endpoints: make([]discoveryv1.Endpoint, 0, min(len(slice.Endpoints), maxEndpointsPerSlice)),
			}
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
		if len(want) > len(placed) {
			added = make([]discoveryv1.Endpoint, 0, len(want)-len(placed))
			for uid, ep := range want {
				if !placed.Has(uid) {
					added = append(added, ep)
				}
			}
		}
		fill := func(sl *slot) {
			n := min(maxEndpointsPerSlice-len(sl.endpoints), len(added))
			if n > 0 {
				sl.endpoints = append(sl.endpoints, added[:n]...)
				added = added[n:]
			}
		}
		if len(added) > 0 {
			sortEndpoints(added)
			for _, sl := range slots {
				if len(sl.endpoints) < maxEndpointsPerSlice && !sameSlice(sl.have, build(sl)) {
					fill(sl)
				}
			}
			for _, sl := range slots {
				fill(sl)
			}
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
			if len(sl.endpoints) == 0 && !keepEmpty {
				if sl.have != nil {
					plan.delete = append(plan.delete, sl.have)
				}
				continue
			}
			slice := build(sl)
			switch {
			case sl.have == nil:
				plan.create = append(plan.create, slice)
			case !sameSlice(sl.have, slice):
				update := &discoveryv1.EndpointSlice{
					TypeMeta:    sl.have.TypeMeta,
					ObjectMeta:  *sl.have.ObjectMeta.DeepCopy(),
					AddressType: slice.AddressType,
					Endpoints:   slice.Endpoints,
					Ports:       slice.Ports,
				}
				update.Labels = slice.Labels
				update.OwnerReferences = slice.OwnerReferences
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

