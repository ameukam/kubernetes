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

package kubelet

import (
	"context"
	"slices"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	kubeapiservertesting "k8s.io/kubernetes/cmd/kube-apiserver/app/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/microvm"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
	"k8s.io/kubernetes/test/integration/framework"
)

// TestMicroVMManager runs the kubelet MicroVM manager with node credentials against an
// API server that enforces the Node authorizer and NodeRestriction, with a fake driver
// on a unix socket. A MicroVM bound to the node runs and reports Running with its
// addresses, one bound to another node is left alone, and a deleted MicroVM is stopped,
// removed and then confirmed deleted by the node.
func TestMicroVMManager(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	ctx, cancel := context.WithCancel(ktesting.Init(t))
	defer cancel()

	server := kubeapiservertesting.StartTestServerOrDie(t, kubeapiservertesting.NewDefaultTestServerOptions(), []string{
		"--runtime-config=compute.k8s.io/v1alpha1=true",
		"--authorization-mode=Node,RBAC",
		"--enable-admission-plugins=NodeRestriction",
	}, framework.SharedEtcd())
	defer server.TearDownFn()

	admin := kubernetes.NewForConfigOrDie(server.ClientConfig)
	ns, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "microvm-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vms := admin.ComputeV1alpha1().MicroVMs(ns.Name)

	driver := microvmtesting.NewDriver()
	manager := microvm.NewManager(microvm.Config{
		NodeName: "node1",
		Client:   mustNodeClient(t, server.ClientConfig, "node1"),
		Driver:   driver.Serve(t),
	})
	managerCtx, stopManager := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() { manager.Run(managerCtx); close(stopped) }()
	defer func() { stopManager(); <-stopped }()

	newVM := func(name, node string) *computev1alpha1.MicroVM {
		return &computev1alpha1.MicroVM{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MicroVMSpec{
				NodeName:   node,
				Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
				BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
			},
		}
	}
	own, err := vms.Create(ctx, newVM("own", "node1"), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	other, err := vms.Create(ctx, newVM("other", "node2"), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	var vm *computev1alpha1.MicroVM
	waitFor(ctx, t, "own to be Running", func() (bool, error) {
		vm, err = vms.Get(ctx, own.Name, metav1.GetOptions{})
		return err == nil && vm.Status.Phase == computev1alpha1.MicroVMRunning, err
	})
	if !meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady) {
		t.Errorf("Ready condition not True: %+v", vm.Status.Conditions)
	}
	var addresses []string
	for _, a := range vm.Status.Addresses {
		addresses = append(addresses, a.IP)
	}
	if !slices.Equal(addresses, driver.Addresses) {
		t.Errorf("addresses = %v, want %v", addresses, driver.Addresses)
	}
	if vm.Status.ObservedGeneration == nil || *vm.Status.ObservedGeneration != own.Generation {
		t.Errorf("observedGeneration = %v, want %d", vm.Status.ObservedGeneration, own.Generation)
	}

	// Once a bound MicroVM is marked for deletion, only its node deletes the object, so
	// the object disappearing proves the node's confirming delete got through.
	if err := vms.Delete(ctx, own.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(ctx, t, "own to be deleted", func() (bool, error) {
		_, err := vms.Get(ctx, own.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
	if run, stop, remove := driver.Counts(); run != 1 || stop != 1 || remove != 1 {
		t.Errorf("driver calls: run %d, stop %d, remove %d; want 1 each", run, stop, remove)
	}
	if driver.Has(string(own.UID)) {
		t.Error("the driver still holds the deleted MicroVM's guest")
	}

	if driver.Has(string(other.UID)) {
		t.Error("node1 ran a MicroVM bound to node2")
	}
	if got, err := vms.Get(ctx, other.Name, metav1.GetOptions{}); err != nil {
		t.Error(err)
	} else if got.Status.Phase != "" {
		t.Errorf("node1 wrote the status of a MicroVM bound to node2: %+v", got.Status)
	}
}

func waitFor(ctx context.Context, t *testing.T, what string, cond func() (bool, error)) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, wait.ForeverTestTimeout, true,
		func(context.Context) (bool, error) { return cond() }); err != nil {
		t.Fatalf("waiting for %s: %v", what, err)
	}
}
