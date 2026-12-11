// Command migration-controller owns the SUSE Observability chart's PVC-backed
// StatefulSets and runs chart migrations.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/controller"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/lease"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	"github.com/stackvista/suse-observability-migration-controller/internal/statefulsets"
	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

var version = "dev"

const (
	defaultNoProgress = 600 * time.Second
	defaultFSRestart  = 120 * time.Second
	defaultListen     = ":8080"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && args[0] == "version" {
		_, _ = fmt.Fprintln(stdout, version)
		return 0
	}
	if len(args) >= 1 && args[0] == "run" {
		return runController(args[1:], stdout, stderr)
	}
	_, _ = fmt.Fprintln(stderr, "usage: migration-controller run [--kubeconfig PATH] | version")
	return 2
}

func splitList(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func envBool(key string) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}

// envDuration reads seconds or a Go duration.
func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	if n, err := strconv.Atoi(v); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

type env struct {
	namespace  string
	podName    string
	listen     string
	scCheck    bool
	offline    []string
	fsRestart  time.Duration
	noProgress time.Duration
}

func readEnv() (env, error) {
	e := env{
		namespace: os.Getenv("NAMESPACE"),
		podName:   os.Getenv("POD_NAME"),
		listen:    os.Getenv("LISTEN_ADDRESS"),
		offline:   splitList(os.Getenv("OFFLINE_STORAGE_CLASSES")),
	}
	if e.namespace == "" {
		return e, errors.New("NAMESPACE is required")
	}
	if e.podName == "" {
		e.podName, _ = os.Hostname()
	}
	if e.listen == "" {
		e.listen = defaultListen
	}
	var err error
	if e.scCheck, err = envBool("STORAGECLASS_CHECK"); err != nil {
		return e, err
	}
	if e.fsRestart, err = envDuration("FS_RESTART_AFTER", defaultFSRestart); err != nil {
		return e, err
	}
	if e.noProgress, err = envDuration("NO_PROGRESS_TIMEOUT", defaultNoProgress); err != nil {
		return e, err
	}
	return e, nil
}

func runController(args []string, stdout, stderr io.Writer) int {
	log := slog.New(slog.NewTextHandler(stderr, nil))
	kubeconfig := ""
	switch {
	case len(args) == 2 && args[0] == "--kubeconfig":
		kubeconfig = args[1]
	case len(args) == 1 && strings.HasPrefix(args[0], "--kubeconfig="):
		kubeconfig = strings.TrimPrefix(args[0], "--kubeconfig=")
	case len(args) != 0:
		_, _ = fmt.Fprintln(stderr, "usage: migration-controller run [--kubeconfig PATH]")
		return 2
	}
	e, err := readEnv()
	if err != nil {
		log.Error("invalid config", "error", err)
		return 2
	}
	client, err := newClient(kubeconfig)
	if err != nil {
		log.Error("cannot build Kubernetes client", "error", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var checker storageclass.Checker = storageclass.NoopChecker{Log: log}
	if e.scCheck {
		checker = storageclass.APIChecker{Client: client, Log: log}
	}
	rec := events.NewK8s(client, clock.Real{}, log)
	step := &statefulsets.Step{
		Namespace: e.namespace, Client: client, Targets: target.ConfigMapSource{Client: client},
		Recorder: rec, Log: log, ResizeCfg: resize.Config{Namespace: e.namespace, OfflineStorageClasses: e.offline},
		Resize: resize.Deps{
			Client: client, Planner: plan.Default{}, Checker: checker, Recorder: rec, Out: stdout, Log: log,
			Executor: &execute.K8s{Client: client, Clock: clock.Real{}, FSRestartAfter: e.fsRestart,
				NoProgressTimeout: e.noProgress, Recorder: rec, Log: log},
		},
	}
	c := &controller.Controller{
		Namespace: e.namespace, Holder: e.podName, Client: client, Steps: []controller.Step{step},
		Recorder: rec, Log: log, Lease: lease.Options{},
		BackoffMin: 10 * time.Second, BackoffMax: 5 * time.Minute,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- controller.Serve(ctx, e.listen, c.Handler()) }()
	log.Info("starting", "version", version, "namespace", e.namespace, "listen", e.listen)
	if err := c.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("pass stopped", "error", err)
	}
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if err != nil {
			log.Error("health server failed", "error", err)
			return 1
		}
	}
	return 0
}

func newClient(kubeconfig string) (kubernetes.Interface, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
		if err == nil {
			return kubernetes.NewForConfig(cfg)
		}
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}
