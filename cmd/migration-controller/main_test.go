package main

import (
	"bytes"
	"testing"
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
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || stdout.String() != tc.out {
			t.Errorf("run(%v) = %d, %q; want %d, %q", tc.args, code, stdout.String(), tc.code, tc.out)
		}
	}
}
