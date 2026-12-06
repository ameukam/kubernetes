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

package microvm

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/component-base/metrics"
	metricstestutil "k8s.io/component-base/metrics/testutil"
	"k8s.io/kubernetes/pkg/features"
	kubeletmetrics "k8s.io/kubernetes/pkg/kubelet/metrics"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

// TestMetrics checks that each MicroVM start is observed once, and that driver calls
// are observed by method and result.
func TestMetrics(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	kubeletmetrics.Register()
	count := func(m metrics.ObserverMetric) uint64 {
		t.Helper()
		n, err := metricstestutil.GetHistogramMetricCount(m)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	runVM := kubeletmetrics.MicroVMDriverOperationsDuration.WithLabelValues("RunVM", codes.OK.String())
	starts, runs := count(kubeletmetrics.MicroVMStartDuration.ObserverMetric), count(runVM)

	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1), newVM("b", 1))
	h.eventually("running", func() bool { return running(h.get("a")) && running(h.get("b")) })
	vm := h.get("a")
	vm.Status.Conditions[0].Status = metav1.ConditionFalse
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("a ready again", func() bool { return running(h.get("a")) })
	// The manager observes a start just after its status write lands.
	startsSince := func() uint64 { return count(kubeletmetrics.MicroVMStartDuration.ObserverMetric) - starts }
	h.eventually("two starts observed", func() bool { return startsSince() >= 2 })
	h.consistently("two starts observed", 200*time.Millisecond, func() bool { return startsSince() == 2 })
	if n := count(runVM) - runs; n != 2 {
		t.Errorf("%d successful RunVM calls observed, want 2", n)
	}
}
