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
	"fmt"
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/record"
)

// TestEventsAreLimited records a failure event per MicroVM, as after a node restart,
// and checks that only a burst is recorded and that long driver messages are cut.
func TestEventsAreLimited(t *testing.T) {
	recorder := record.NewFakeRecorder(1000)
	m := NewManager(Config{Recorder: recorder})
	for i := range 4 * eventBurst {
		m.event(newVM(fmt.Sprintf("vm-%d", i), 1), v1.EventTypeWarning, ReasonGuestLost, strings.Repeat("x", 4*maxEventMessageLength))
	}
	events := drain(recorder)
	// The limiter may refill a token or two while the loop runs.
	if len(events) < eventBurst || len(events) > eventBurst+2 {
		t.Errorf("%d events recorded, want about %d", len(events), eventBurst)
	}
	if want := len("Warning "+ReasonGuestLost+" ") + maxEventMessageLength; len(events[0]) != want {
		t.Errorf("event of %d bytes, want %d", len(events[0]), want)
	}
}

func drain(recorder *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-recorder.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}
