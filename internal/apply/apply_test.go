package apply_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/apply"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

const protocolEnv = "KAFKA_CFG_INTER_BROKER_PROTOCOL_VERSION"

func tgt(t *testing.T, size string) target.Target {
	t.Helper()
	tg, err := target.Parse(DesiredCM("kafka", size, "gp3"))
	if err != nil {
		t.Fatal(err)
	}
	return tg
}

func get(t *testing.T, c *fake.Clientset) *appsv1.StatefulSet {
	t.Helper()
	s, err := c.AppsV1().StatefulSets(NS).Get(context.Background(), "kafka", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func create(t *testing.T, c *fake.Clientset, tg target.Target) *appsv1.StatefulSet {
	t.Helper()
	if _, err := apply.Apply(context.Background(), c, apply.Desired(tg, nil, nil), nil); err != nil {
		t.Fatal(err)
	}
	return get(t, c)
}

func TestApplyCreatesOwnedStatefulSet(t *testing.T) {
	c := fake.NewClientset()
	s := create(t, c, tgt(t, "50Gi"))
	if len(s.OwnerReferences) != 1 || s.OwnerReferences[0].UID != "uid-cm-kafka" || !*s.OwnerReferences[0].Controller {
		t.Errorf("owner = %+v", s.OwnerReferences)
	}
	if *s.Spec.Replicas != 1 {
		t.Errorf("replicas = %d", *s.Spec.Replicas)
	}
}

func TestReplicasOwnedBySTSBackupIsTakenOver(t *testing.T) {
	c := fake.NewClientset()
	tg := tgt(t, "50Gi")
	s := create(t, c, tg)
	s.Spec.Replicas = Ptr(int32(0))
	if _, err := c.AppsV1().StatefulSets(NS).Update(context.Background(), s, metav1.UpdateOptions{FieldManager: "sts-backup"}); err != nil {
		t.Fatal(err)
	}
	live := get(t, c)
	if !apply.ReplicasOwnedElsewhere(live) {
		t.Fatal("sts-backup ownership not detected")
	}
	if _, err := apply.Apply(context.Background(), c, apply.Desired(tg, live, nil), live); err != nil {
		t.Fatal(err)
	}
	s = get(t, c)
	if *s.Spec.Replicas != 1 {
		t.Errorf("replicas = %d", *s.Spec.Replicas)
	}
	for _, mf := range s.ManagedFields {
		if mf.Manager == "sts-backup" {
			t.Errorf("sts-backup still manages %s", mf.FieldsV1.GetRawString())
		}
	}
	live = get(t, c)
	if _, err := apply.Apply(context.Background(), c, apply.Desired(tg, live, nil), live); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if s = get(t, c); *s.Spec.Replicas != 1 {
		t.Errorf("replicas after second pass = %d", *s.Spec.Replicas)
	}
}

func TestOtherConflictIsReportedNotOverwritten(t *testing.T) {
	c := fake.NewClientset()
	tg := tgt(t, "50Gi")
	s := create(t, c, tg)
	s.Spec.Template.Spec.Containers[0].Image = "example.com/hand-edit:2"
	if _, err := c.AppsV1().StatefulSets(NS).Update(context.Background(), s, metav1.UpdateOptions{FieldManager: "kubectl-edit"}); err != nil {
		t.Fatal(err)
	}
	live := get(t, c)
	_, err := apply.Apply(context.Background(), c, apply.Desired(tg, live, nil), live)
	var ce *apply.ConflictError
	if !errors.As(err, &ce) || len(ce.Conflicts) == 0 || !strings.Contains(ce.Error(), "kubectl-edit") || !strings.Contains(ce.Error(), "image") {
		t.Fatalf("err = %v", err)
	}
	if got := get(t, c).Spec.Template.Spec.Containers[0].Image; got != "example.com/hand-edit:2" {
		t.Errorf("image overwritten: %s", got)
	}
}

func TestKafkaProtocolEnvUsesLiveValue(t *testing.T) {
	c := fake.NewClientset()
	tg := tgt(t, "50Gi")
	s := create(t, c, tg)
	s.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: protocolEnv, Value: "3.6"}}
	if _, err := c.AppsV1().StatefulSets(NS).Update(context.Background(), s, metav1.UpdateOptions{FieldManager: "kafkaup-operator"}); err != nil {
		t.Fatal(err)
	}
	live := get(t, c)
	if _, err := apply.Apply(context.Background(), c, apply.Desired(tg, live, nil), live); err != nil {
		t.Fatal(err)
	}
	if env := get(t, c).Spec.Template.Spec.Containers[0].Env; len(env) != 1 || env[0].Value != "3.6" {
		t.Errorf("env = %+v", env)
	}
}

func TestDesiredCarriesEnvFromDeletedAndKeepsLiveVCTs(t *testing.T) {
	tg := tgt(t, "60Gi")
	prev := tg.Spec.DeepCopy()
	prev.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: protocolEnv, Value: "3.6"}, {Name: "OTHER", Value: "x"}}
	d := apply.Desired(tg, nil, prev)
	if env := d.Spec.Template.Spec.Containers[0].Env; len(env) != 1 || env[0].Value != "3.6" {
		t.Errorf("env = %+v", env)
	}
	if q := d.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]; q.Cmp(Q("60Gi")) != 0 {
		t.Errorf("created template = %s", q.String())
	}
	live := tg.Spec.DeepCopy()
	live.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage] = Q("50Gi")
	d = apply.Desired(tg, live, nil)
	if q := d.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]; q.Cmp(Q("50Gi")) != 0 {
		t.Errorf("live template replaced: %s", q.String())
	}
}
