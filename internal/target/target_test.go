package target_test

import (
	"context"
	"strings"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func TestLoadParsesAndSorts(t *testing.T) {
	kafka := DesiredCM("kafka", "60Gi", "gp3")
	es := DesiredCM("elasticsearch", "50Gi", "")
	other := DesiredCM("x", "1Gi", "gp3")
	other.Labels = nil
	c := fake.NewClientset(kafka, es, other)

	got, err := target.ConfigMapSource{Client: c}.Load(context.Background(), NS)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].StatefulSet != "elasticsearch" || got[1].StatefulSet != "kafka" {
		t.Fatalf("got %+v", got)
	}
	if got[0].VCTs[0].StorageClassName != nil {
		t.Errorf("storageClassName should be nil when omitted")
	}
	k := got[1]
	if q := k.VCTs[0].Storage; q.Cmp(Q("60Gi")) != 0 || *k.VCTs[0].StorageClassName != "gp3" {
		t.Errorf("bad parse: %+v", k.VCTs[0])
	}
	if k.ConfigMap != "kafka-desired-spec" || k.ConfigMapUID != "uid-cm-kafka" || k.Spec.Namespace != NS {
		t.Errorf("bad target: %+v", k)
	}
}

func TestLoadRejectsBadAndDuplicate(t *testing.T) {
	good := DesiredCM("kafka", "1Gi", "gp3").Data["statefulset.yaml"]
	bad := map[string]string{
		"empty":          "",
		"not yaml":       "{",
		"wrong kind":     strings.Replace(good, "kind: StatefulSet", "kind: Deployment", 1),
		"no name":        strings.Replace(good, "  name: kafka\n", "", 1),
		"other ns":       strings.Replace(good, "metadata:\n  name: kafka", "metadata:\n  name: kafka\n  namespace: elsewhere", 1),
		"bad quantity":   strings.Replace(good, "storage: 1Gi", "storage: lots", 1),
		"no access mode": strings.Replace(good, "accessModes: [ReadWriteOnce]", "accessModes: []", 1),
		"no vcts":        good[:strings.Index(good, "  volumeClaimTemplates:")],
		"unknown field":  good + "bogus: 1\n",
	}
	for name, m := range bad {
		t.Run(name, func(t *testing.T) {
			c := fake.NewClientset(DesiredCMYAML("kafka", m))
			if _, err := (target.ConfigMapSource{Client: c}).Load(context.Background(), NS); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	t.Run("duplicate statefulset", func(t *testing.T) {
		b := DesiredCM("kafka", "1Gi", "gp3")
		b.Name = "other"
		c := fake.NewClientset(DesiredCM("kafka", "1Gi", "gp3"), b)
		if _, err := (target.ConfigMapSource{Client: c}).Load(context.Background(), NS); err == nil {
			t.Fatal("expected error")
		}
	})
}
