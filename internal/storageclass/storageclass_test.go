package storageclass_test

import (
	"context"
	"strings"
	"testing"

	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
)

func sc(name string, allow *bool) *storagev1.StorageClass {
	return &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}, AllowVolumeExpansion: allow}
}

func TestAPIChecker(t *testing.T) {
	yes, no := true, false
	c := fake.NewSimpleClientset(sc("gp3", &yes), sc("local", &no), sc("unset", nil))
	chk := storageclass.APIChecker{Client: c}
	for name, want := range map[string]storageclass.Verdict{
		"gp3": storageclass.Yes, "local": storageclass.No, "unset": storageclass.No, "missing": storageclass.No,
	} {
		got, err := chk.Expandable(context.Background(), name)
		if err != nil || got != want {
			t.Errorf("%s: %v %v, want %v", name, got, err, want)
		}
	}
}

func TestAPICheckerForbidden(t *testing.T) {
	c := fake.NewSimpleClientset()
	c.PrependReactor("get", "storageclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(storagev1.Resource("storageclasses"), "gp3", nil)
	})
	_, err := storageclass.APIChecker{Client: c}.Expandable(context.Background(), "gp3")
	if err == nil || !strings.Contains(err.Error(), "ClusterRole") || !strings.Contains(err.Error(), "storageclasses") {
		t.Fatalf("err = %v", err)
	}
}
