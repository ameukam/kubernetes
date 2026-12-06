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

package node

import (
	"context"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	kubeapiservertesting "k8s.io/kubernetes/cmd/kube-apiserver/app/testing"
	"k8s.io/kubernetes/pkg/controller/microvmnode"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/integration/framework"
	"k8s.io/utils/clock"
)

// TestMicroVMNodeController runs the MicroVM node controller against a real API
// server: when a node stops being ready its running MicroVM is marked not ready, and
// when the node is deleted its MicroVMs are deleted, including one left Terminating
// because no node is left to confirm its deletion.
func TestMicroVMNodeController(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	ctx, cancel := context.WithCancel(ktesting.Init(t))
	defer cancel()

	server := kubeapiservertesting.StartTestServerOrDie(t, kubeapiservertesting.NewDefaultTestServerOptions(),
		[]string{"--runtime-config=compute.k8s.io/v1alpha1=true"}, framework.SharedEtcd())
	defer server.TearDownFn()
	client := kubernetes.NewForConfigOrDie(server.ClientConfig)

	setNodeReady := func(node *v1.Node, status v1.ConditionStatus) {
		t.Helper()
		node.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: status, LastHeartbeatTime: metav1.Now()}}
		if _, err := client.CoreV1().Nodes().UpdateStatus(ctx, node, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	node, err := client.CoreV1().Nodes().Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node1"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	setNodeReady(node, v1.ConditionTrue)

	ns, err := client.CoreV1().Namespaces().Create(ctx, &v1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "microvm-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vms := client.ComputeV1alpha1().MicroVMs(ns.Name)
	running := func(name string) *computev1alpha1.MicroVM {
		t.Helper()
		vm, err := vms.Create(ctx, &computev1alpha1.MicroVM{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MicroVMSpec{
				NodeName:   "node1",
				Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
				BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		vm.Status.Phase = computev1alpha1.MicroVMRunning
		vm.Status.Conditions = []metav1.Condition{{
			Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionTrue, Reason: "GuestReady",
			ObservedGeneration: vm.Generation, LastTransitionTime: metav1.Now(),
		}}
		vm, err = vms.UpdateStatus(ctx, vm, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return vm
	}
	vm := running("vm")
	terminating := running("terminating")
	if err := vms.Delete(ctx, terminating.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	factory := informers.NewSharedInformerFactory(client, 0)
	controller, err := microvmnode.New(client, factory.Core().V1().Nodes(), factory.Compute().V1alpha1().MicroVMs(), time.Second, clock.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	factory.Start(ctx.Done())
	defer func() {
		cancel() // informers stop only once the context is done
		factory.Shutdown()
	}()
	go controller.Run(ctx, 1)

	waitFor := func(what string, cond func() (bool, error)) {
		t.Helper()
		if err := wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, wait.ForeverTestTimeout, true,
			func(context.Context) (bool, error) { return cond() }); err != nil {
			t.Fatalf("waiting for %s: %v", what, err)
		}
	}

	node, err = client.CoreV1().Nodes().Get(ctx, "node1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	setNodeReady(node, v1.ConditionUnknown)
	waitFor("vm to be marked not ready", func() (bool, error) {
		got, err := vms.Get(ctx, vm.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, computev1alpha1.MicroVMConditionReady)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == microvmnode.ReasonNodeNotReady, nil
	})

	if err := client.CoreV1().Nodes().Delete(ctx, "node1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{vm.Name, terminating.Name} {
		waitFor(name+" to be deleted", func() (bool, error) {
			_, err := vms.Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		})
	}
}
