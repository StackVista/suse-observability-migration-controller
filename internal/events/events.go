// Package events records Kubernetes Events on the objects the controller touches.
package events

import (
	"context"
	"log/slog"
	"os"
	"sync"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
)

const controllerName = "suse-observability-migration-controller"

// Recorder records Events; Flush writes the buffered ones.
type Recorder interface {
	Normal(obj corev1.ObjectReference, reason, msg string)
	Warning(obj corev1.ObjectReference, reason, msg string)
	Flush(ctx context.Context)
}

// StatefulSetRef refers to a StatefulSet by name.
func StatefulSetRef(ns, name string) corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "apps/v1", Kind: "StatefulSet", Namespace: ns, Name: name}
}

// PVCRef refers to a PersistentVolumeClaim by name.
func PVCRef(ns, name string) corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: ns, Name: name}
}

type pending struct {
	obj    corev1.ObjectReference
	typ    string
	reason string
	msg    string
}

// K8s buffers events and writes them to events.k8s.io/v1 on Flush.
type K8s struct {
	client kubernetes.Interface
	clock  clock.Clock
	log    *slog.Logger
	host   string

	mu  sync.Mutex
	buf []pending
}

// NewK8s returns a Recorder that writes to the API server.
func NewK8s(c kubernetes.Interface, clk clock.Clock, log *slog.Logger) *K8s {
	host, _ := os.Hostname()
	return &K8s{client: c, clock: clk, log: log, host: host}
}

func (k *K8s) add(obj corev1.ObjectReference, typ, reason, msg string) {
	k.log.Info("event", "type", typ, "reason", reason, "kind", obj.Kind, "name", obj.Name, "message", msg)
	k.mu.Lock()
	defer k.mu.Unlock()
	k.buf = append(k.buf, pending{obj, typ, reason, msg})
}

func (k *K8s) Normal(obj corev1.ObjectReference, reason, msg string) {
	k.add(obj, corev1.EventTypeNormal, reason, msg)
}

func (k *K8s) Warning(obj corev1.ObjectReference, reason, msg string) {
	k.add(obj, corev1.EventTypeWarning, reason, msg)
}

// Flush writes the buffered Events; write errors are logged, not returned.
func (k *K8s) Flush(ctx context.Context) {
	k.mu.Lock()
	buf := k.buf
	k.buf = nil
	k.mu.Unlock()
	for _, p := range buf {
		ev := &eventsv1.Event{
			ObjectMeta:          metav1.ObjectMeta{GenerateName: controllerName + "-", Namespace: p.obj.Namespace},
			EventTime:           metav1.NewMicroTime(k.clock.Now()),
			ReportingController: controllerName,
			ReportingInstance:   k.host,
			Action:              "Migrate",
			Reason:              p.reason,
			Regarding:           p.obj,
			Note:                p.msg,
			Type:                p.typ,
		}
		_, err := k.client.EventsV1().Events(p.obj.Namespace).Create(ctx, ev, metav1.CreateOptions{})
		if err != nil {
			k.log.Error("failed to create event", "reason", p.reason, "name", p.obj.Name, "error", err)
		}
	}
}
