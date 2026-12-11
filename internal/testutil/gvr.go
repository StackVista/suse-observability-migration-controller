package testutil

import "k8s.io/apimachinery/pkg/runtime/schema"

var (
	schemaApps  = schema.GroupVersion{Group: "apps", Version: "v1"}
	schemaCoord = schema.GroupVersion{Group: "coordination.k8s.io", Version: "v1"}
)
