package events

import (
	"context"
	"sync"

	corev1 "k8s.io/api/core/v1"
)

// Recorded is one Event captured by Fake.
type Recorded struct {
	Object  corev1.ObjectReference
	Type    string
	Reason  string
	Message string
}

// Fake is an in-memory Recorder for tests.
type Fake struct {
	mu      sync.Mutex
	Events  []Recorded
	Flushes int
	// FlushCtxErrs holds ctx.Err() as seen by each Flush.
	FlushCtxErrs []error
}

func (f *Fake) add(obj corev1.ObjectReference, typ, reason, msg string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Events = append(f.Events, Recorded{obj, typ, reason, msg})
}

func (f *Fake) Normal(obj corev1.ObjectReference, reason, msg string) {
	f.add(obj, corev1.EventTypeNormal, reason, msg)
}

func (f *Fake) Warning(obj corev1.ObjectReference, reason, msg string) {
	f.add(obj, corev1.EventTypeWarning, reason, msg)
}

func (f *Fake) Flush(ctx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Flushes++
	f.FlushCtxErrs = append(f.FlushCtxErrs, ctx.Err())
}

// Reasons returns the reasons of the recorded Events in order.
func (f *Fake) Reasons() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.Events))
	for _, e := range f.Events {
		out = append(out, e.Reason)
	}
	return out
}
