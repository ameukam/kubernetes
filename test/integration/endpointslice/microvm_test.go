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

package endpointslice

import (
	"context"
	"maps"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	kubeapiservertesting "k8s.io/kubernetes/cmd/kube-apiserver/app/testing"
	"k8s.io/kubernetes/pkg/controller/microvmendpoints"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/integration/framework"
	"k8s.io/utils/ptr"
)

// TestMicroVMEndpoints runs the MicroVM endpoints controller against a dual-stack API
// server: a selectorless Service that selects MicroVMs gets one EndpointSlice per IP
// family, endpoints follow the MicroVMs' readiness and deletion, and slices that did
// not change are not written again.
func TestMicroVMEndpoints(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	ctx, cancel := context.WithCancel(ktesting.Init(t))
	defer cancel()

	server := kubeapiservertesting.StartTestServerOrDie(t, kubeapiservertesting.NewDefaultTestServerOptions(), []string{
		"--runtime-config=compute.k8s.io/v1alpha1=true",
		"--service-cluster-ip-range=10.0.0.0/16,fd00:10:96::/112",
	}, framework.SharedEtcd())
	defer server.TearDownFn()
	client := kubernetes.NewForConfigOrDie(server.ClientConfig)

	ns, err := client.CoreV1().Namespaces().Create(ctx, &v1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "microvm-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vms := client.ComputeV1alpha1().MicroVMs(ns.Name)
	setNodeReady := func(status v1.ConditionStatus) {
		t.Helper()
		node, err := client.CoreV1().Nodes().Get(ctx, "node1", metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			node, err = client.CoreV1().Nodes().Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node1"}}, metav1.CreateOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
		node.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: status, LastHeartbeatTime: metav1.Now(), LastTransitionTime: metav1.Now()}}
		if _, err := client.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	setNodeReady(v1.ConditionTrue)
	setStatus := func(vm *computev1alpha1.MicroVM, ready metav1.ConditionStatus, addresses ...string) *computev1alpha1.MicroVM {
		t.Helper()
		vm.Status.Phase = computev1alpha1.MicroVMRunning
		vm.Status.Addresses = nil
		for _, a := range addresses {
			vm.Status.Addresses = append(vm.Status.Addresses, computev1alpha1.MicroVMAddress{IP: a})
		}
		vm.Status.Conditions = []metav1.Condition{{
			Type: computev1alpha1.MicroVMConditionReady, Status: ready, Reason: "Test",
			ObservedGeneration: vm.Generation, LastTransitionTime: metav1.Now(),
		}}
		vm, err := vms.UpdateStatus(ctx, vm, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return vm
	}
	create := func(name string) *computev1alpha1.MicroVM {
		t.Helper()
		vm, err := vms.Create(ctx, &computev1alpha1.MicroVM{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": "web"}},
			Spec: computev1alpha1.MicroVMSpec{
				NodeName:   "node1",
				Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
				BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return vm
	}
	a := setStatus(create("a"), metav1.ConditionTrue, "10.244.1.7", "fd00:10:244:1::7")
	b := setStatus(create("b"), metav1.ConditionFalse, "10.244.1.8")

	factory := informers.NewSharedInformerFactory(client, 0)
	controller, err := microvmendpoints.New(client, factory.Core().V1().Services(), factory.Compute().V1alpha1().MicroVMs(), factory.Discovery().V1().EndpointSlices(), factory.Core().V1().Nodes())
	if err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	defer func() {
		cancel() // informers stop only once the context is done
		factory.Shutdown()
	}()
	go controller.Run(ctx, 1)

	if _, err := client.CoreV1().Services(ns.Name).Create(ctx, &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Annotations: map[string]string{computev1alpha1.MicroVMSelectorAnnotation: "app=web"}},
		Spec: v1.ServiceSpec{
			IPFamilyPolicy: ptr.To(v1.IPFamilyPolicyRequireDualStack),
			Ports:          []v1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(8080)}},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// conditions returns "ready/serving/terminating" per MicroVM, per slice.
	conditions := func() (map[string]map[string]string, error) {
		list, err := client.DiscoveryV1().EndpointSlices(ns.Name).List(ctx, metav1.ListOptions{LabelSelector: discoveryv1.LabelServiceName + "=web"})
		if err != nil {
			return nil, err
		}
		out := map[string]map[string]string{}
		for _, slice := range list.Items {
			out[slice.Name] = map[string]string{}
			for _, ep := range slice.Endpoints {
				c := ep.Conditions
				out[slice.Name][ep.TargetRef.Name] = tf(c.Ready) + "/" + tf(c.Serving) + "/" + tf(c.Terminating)
			}
		}
		return out, nil
	}
	waitFor := func(what string, want map[string]map[string]string) {
		t.Helper()
		var got map[string]map[string]string
		if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
			got, err = conditions()
			return maps.EqualFunc(got, want, maps.Equal), err
		}); err != nil {
			t.Fatalf("waiting for %s: got %v, want %v: %v", what, got, want, err)
		}
	}

	waitFor("slices for both families", map[string]map[string]string{
		"web-microvm-ipv4-0": {"a": "T/T/F", "b": "F/F/F"},
		"web-microvm-ipv6-0": {"a": "T/T/F"},
	})

	// Unchanged slices are not written again.
	versions := func() map[string]string {
		list, err := client.DiscoveryV1().EndpointSlices(ns.Name).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, s := range list.Items {
			out[s.Name] = s.ResourceVersion
		}
		return out
	}
	before := versions()
	b = setStatus(b, metav1.ConditionFalse, "10.244.1.8") // an update that changes no endpoint
	time.Sleep(time.Second)
	if after := versions(); !maps.Equal(before, after) {
		t.Errorf("slices were rewritten without a change: %v, then %v", before, after)
	}

	setStatus(b, metav1.ConditionTrue, "10.244.1.8")
	waitFor("b to be ready", map[string]map[string]string{
		"web-microvm-ipv4-0": {"a": "T/T/F", "b": "T/T/F"},
		"web-microvm-ipv6-0": {"a": "T/T/F"},
	})

	// A bound MicroVM stays Terminating until its node confirms the deletion.
	if err := vms.Delete(ctx, a.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor("a to be terminating", map[string]map[string]string{
		"web-microvm-ipv4-0": {"a": "F/T/T", "b": "T/T/F"},
		"web-microvm-ipv6-0": {"a": "F/T/T"},
	})

	// No endpoint on a node that is not Ready serves.
	setNodeReady(v1.ConditionUnknown)
	waitFor("node1 not ready", map[string]map[string]string{
		"web-microvm-ipv4-0": {"a": "F/F/T", "b": "F/F/F"},
		"web-microvm-ipv6-0": {"a": "F/F/T"},
	})
	setNodeReady(v1.ConditionTrue)
	waitFor("node1 ready again", map[string]map[string]string{
		"web-microvm-ipv4-0": {"a": "F/T/T", "b": "T/T/F"},
		"web-microvm-ipv6-0": {"a": "F/T/T"},
	})
}

func tf(b *bool) string {
	if b != nil && *b {
		return "T"
	}
	return "F"
}
