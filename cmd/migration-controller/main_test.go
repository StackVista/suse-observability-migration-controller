package main

import (
	"bytes"
	"testing"
	"time"
)

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"version"}, 0, "dev\n"},
		{nil, 2, ""},
		{[]string{"unknown"}, 2, ""},
		{[]string{"run", "extra"}, 2, ""},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || stdout.String() != tc.out {
			t.Errorf("run(%v) = %d, %q; want %d, %q", tc.args, code, stdout.String(), tc.code, tc.out)
		}
	}
}

func TestReadEnv(t *testing.T) {
	t.Setenv("NAMESPACE", "so")
	t.Setenv("POD_NAME", "mc-0")
	e, err := readEnv()
	if err != nil {
		t.Fatal(err)
	}
	if e.listen != defaultListen || e.scCheck || e.offline != nil || e.fsRestart != defaultFSRestart || e.noProgress != defaultNoProgress || e.podName != "mc-0" {
		t.Errorf("defaults: %+v", e)
	}
	t.Setenv("STORAGECLASS_CHECK", "true")
	t.Setenv("OFFLINE_STORAGE_CLASSES", " a, ,b ")
	t.Setenv("FS_RESTART_AFTER", "30")
	t.Setenv("NO_PROGRESS_TIMEOUT", "5m")
	t.Setenv("LISTEN_ADDRESS", ":9000")
	if e, err = readEnv(); err != nil {
		t.Fatal(err)
	}
	if !e.scCheck || len(e.offline) != 2 || e.offline[1] != "b" || e.fsRestart != 30*time.Second || e.noProgress != 5*time.Minute || e.listen != ":9000" {
		t.Errorf("overrides: %+v", e)
	}
	t.Setenv("NAMESPACE", "")
	if _, err := readEnv(); err == nil {
		t.Error("missing NAMESPACE accepted")
	}
}
