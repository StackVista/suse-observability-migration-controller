package execute_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func TestRestartWaitsForReadyReplicas(t *testing.T) {
	sts := STS("kafka", "data", "50Gi", "gp3")
	sts.Spec.Replicas = Ptr(int32(2))
	sts.Status.ReadyReplicas = 1
	pod := Pod("kafka", 0, "data")
	pod.OwnerReferences = []metav1.OwnerReference{{Kind: "StatefulSet", Name: "kafka"}}
	c := fake.NewSimpleClientset(sts, pod, PVC("data", "kafka", 0, "50Gi"))
	sim := NewSim(c, clock.NewFake(time.Now()))
	sim.OnPVCGet = nil
	deleted := func() bool {
		for _, a := range c.Actions() {
			if a.GetVerb() == "delete" && a.GetResource().Resource == "pods" {
				return true
			}
		}
		return false
	}
	k := &execute.K8s{Client: c, Clock: clock.NewFake(time.Now()), Poll: time.Millisecond,
		Recorder: &events.Fake{}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan error, 1)
	go func() { done <- k.RestartPod(context.Background(), pod) }()
	time.Sleep(50 * time.Millisecond)
	if deleted() {
		t.Fatal("pod deleted while a replica was not ready")
	}
	s, _ := c.AppsV1().StatefulSets(NS).Get(context.Background(), "kafka", metav1.GetOptions{})
	s.Status.ReadyReplicas = 2
	if _, err := c.AppsV1().StatefulSets(NS).UpdateStatus(context.Background(), s, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("restart did not proceed")
	}
	if !deleted() {
		t.Error("pod not deleted")
	}
}

func TestRestartReadinessWaitIsBounded(t *testing.T) {
	sts := STS("kafka", "data", "50Gi", "gp3")
	sts.Spec.Replicas = Ptr(int32(2))
	sts.Status.ReadyReplicas = 1
	pod := Pod("kafka", 0, "data")
	pod.OwnerReferences = []metav1.OwnerReference{{Kind: "StatefulSet", Name: "kafka"}}
	c := fake.NewSimpleClientset(sts, pod)
	clk := clock.NewFake(time.Now())
	rec := &events.Fake{}
	k := &execute.K8s{Client: c, Clock: clk, Poll: time.Millisecond, NoProgressTimeout: time.Minute,
		Recorder: rec, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan error, 1)
	go func() { done <- k.RestartPod(context.Background(), pod) }()
	time.Sleep(20 * time.Millisecond)
	clk.Advance(2 * time.Minute)
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "1/2 replicas ready") {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("wait not bounded")
	}
	if r := rec.Reasons(); len(r) != 1 || r[0] != execute.ReasonReplicasNotReady {
		t.Errorf("reasons = %v", r)
	}
	for _, a := range c.Actions() {
		if a.GetVerb() == "delete" {
			t.Error("pod deleted")
		}
	}
}
