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

package network

import (
	"context"
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/e2e/framework"
	e2enode "k8s.io/kubernetes/test/e2e/framework/node"
	e2eskipper "k8s.io/kubernetes/test/e2e/framework/skipper"
	"k8s.io/kubernetes/test/e2e/network/common"
	"k8s.io/utils/ptr"
)

var _ = common.SIGDescribe("MicroVM endpoints", framework.WithFeatureGate(features.MicroVM), func() {
	f := framework.NewDefaultFramework("microvm-endpoints")

	ginkgo.It("should publish the MicroVMs a Service selects in its EndpointSlices", func(ctx context.Context) {
		cs := f.ClientSet
		vms := cs.ComputeV1alpha1().MicroVMs(f.Namespace.Name)

		ginkgo.By("finding a ready node without a ready MicroVM driver")
		// The kubelet of such a node leaves MicroVM status alone, so the test writes it.
		nodes, err := e2enode.GetReadySchedulableNodes(ctx, cs)
		framework.ExpectNoError(err)
		var nodeName string
		for _, node := range nodes.Items {
			hasDriver := false
			for _, cond := range node.Status.Conditions {
				hasDriver = hasDriver || (cond.Type == "MicroVMDriverReady" && cond.Status == v1.ConditionTrue)
			}
			if !hasDriver {
				nodeName = node.Name
				break
			}
		}
		if nodeName == "" {
			e2eskipper.Skipf("every ready node has a MicroVM driver, which would run the MicroVMs whose status this test writes")
		}

		// Addresses from the documentation ranges, one per family, by MicroVM.
		hosts := map[string]string{"a": "10", "b": "11"}
		setStatus := func(name string, phase computev1alpha1.MicroVMPhase, ready metav1.ConditionStatus) {
			ginkgo.GinkgoHelper()
			framework.ExpectNoError(retry.RetryOnConflict(retry.DefaultRetry, func() error {
				vm, err := vms.Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					return err
				}
				vm.Status = computev1alpha1.MicroVMStatus{
					Phase:              phase,
					ObservedGeneration: &vm.Generation,
					Addresses:          []computev1alpha1.MicroVMAddress{{IP: "192.0.2." + hosts[name]}, {IP: "2001:db8::" + hosts[name]}},
					Conditions: []metav1.Condition{{
						Type: computev1alpha1.MicroVMConditionReady, Status: ready, Reason: "Test",
						ObservedGeneration: vm.Generation, LastTransitionTime: metav1.Now(),
					}},
				}
				_, err = vms.UpdateStatus(ctx, vm, metav1.UpdateOptions{})
				return err
			}))
		}
		create := func(name string, ready metav1.ConditionStatus) {
			ginkgo.GinkgoHelper()
			_, err := vms.Create(ctx, &computev1alpha1.MicroVM{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": "web"}},
				Spec: computev1alpha1.MicroVMSpec{
					NodeName:   nodeName,
					Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
					BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
				},
			}, metav1.CreateOptions{})
			framework.ExpectNoError(err)
			// A bound MicroVM waits for its node to confirm its deletion, which a node
			// without a driver never does.
			ginkgo.DeferCleanup(func(ctx context.Context) error {
				err := vms.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
				if apierrors.IsNotFound(err) {
					return nil
				}
				return err
			})
			setStatus(name, computev1alpha1.MicroVMRunning, ready)
		}

		ginkgo.By("creating two MicroVMs, one of them ready")
		create("a", metav1.ConditionTrue)
		create("b", metav1.ConditionFalse)

		ginkgo.By("creating a Service that selects them")
		svc, err := cs.CoreV1().Services(f.Namespace.Name).Create(ctx, &v1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "web",
				Annotations: map[string]string{computev1alpha1.MicroVMSelectorAnnotation: "app=web"},
			},
			Spec: v1.ServiceSpec{Ports: []v1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)}}},
		}, metav1.CreateOptions{})
		framework.ExpectNoError(err)

		// endpoints returns "ready/serving/terminating" per MicroVM, over all slices.
		endpoints := func(ctx context.Context) (map[string]string, error) {
			list, err := cs.DiscoveryV1().EndpointSlices(f.Namespace.Name).List(ctx, metav1.ListOptions{
				LabelSelector: discoveryv1.LabelServiceName + "=" + svc.Name,
			})
			if err != nil {
				return nil, err
			}
			out := map[string]string{}
			for _, slice := range list.Items {
				if slice.Labels[discoveryv1.LabelManagedBy] != "microvm-endpoints.compute.k8s.io" {
					return nil, fmt.Errorf("slice %s is managed by %q", slice.Name, slice.Labels[discoveryv1.LabelManagedBy])
				}
				for _, ep := range slice.Endpoints {
					c := ep.Conditions
					out[ep.TargetRef.Name] = fmt.Sprintf("%t/%t/%t", ptr.Deref(c.Ready, false), ptr.Deref(c.Serving, false), ptr.Deref(c.Terminating, false))
				}
			}
			return out, nil
		}
		expect := func(want map[string]string) {
			ginkgo.GinkgoHelper()
			gomega.Eventually(ctx, endpoints).WithTimeout(time.Minute).Should(gomega.Equal(want))
		}
		expect(map[string]string{"a": "true/true/false", "b": "false/false/false"})

		ginkgo.By("making the second MicroVM ready")
		setStatus("b", computev1alpha1.MicroVMRunning, metav1.ConditionTrue)
		expect(map[string]string{"a": "true/true/false", "b": "true/true/false"})

		ginkgo.By("failing the first MicroVM")
		setStatus("a", computev1alpha1.MicroVMFailed, metav1.ConditionFalse)
		expect(map[string]string{"b": "true/true/false"})

		ginkgo.By("removing the Service's MicroVM selector")
		svc, err = cs.CoreV1().Services(f.Namespace.Name).Get(ctx, svc.Name, metav1.GetOptions{})
		framework.ExpectNoError(err)
		delete(svc.Annotations, computev1alpha1.MicroVMSelectorAnnotation)
		_, err = cs.CoreV1().Services(f.Namespace.Name).Update(ctx, svc, metav1.UpdateOptions{})
		framework.ExpectNoError(err)
		gomega.Eventually(ctx, func(ctx context.Context) ([]discoveryv1.EndpointSlice, error) {
			list, err := cs.DiscoveryV1().EndpointSlices(f.Namespace.Name).List(ctx, metav1.ListOptions{
				LabelSelector: discoveryv1.LabelManagedBy + "=microvm-endpoints.compute.k8s.io",
			})
			if err != nil {
				return nil, err
			}
			return list.Items, nil
		}).WithTimeout(time.Minute).Should(gomega.BeEmpty())
	})
})
