/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

// PrimaryChecker reports whether a given pod is currently acting as the
// writable primary/master for its database engine. Implementations are
// expected to be resilient to transient errors: a non-nil error simply means
// "could not determine", not "definitely not primary".
type PrimaryChecker interface {
	IsPrimary(ctx context.Context, namespace, podName string, engine dbaasv1.DatabaseEngine, username, password string, port int32) (bool, error)
}

// execPrimaryChecker determines the primary by exec'ing a small,
// engine-specific check command into the candidate pod and inspecting its
// exit code. Credentials are always supplied by the caller (not read from the
// pod's own environment) because HA secondaries intentionally omit some of
// the superuser env vars set on the primary (see mongoHAEntrypointCommand).
type execPrimaryChecker struct {
	restConfig *rest.Config
	clientset  kubernetes.Interface
}

// NewExecPrimaryChecker builds a PrimaryChecker that execs into pods via the
// Kubernetes API server (pods/exec subresource).
func NewExecPrimaryChecker(restConfig *rest.Config, clientset kubernetes.Interface) PrimaryChecker {
	return &execPrimaryChecker{restConfig: restConfig, clientset: clientset}
}

func (c *execPrimaryChecker) IsPrimary(ctx context.Context, namespace, podName string, engine dbaasv1.DatabaseEngine, username, password string, port int32) (bool, error) {
	command := primaryCheckCommand(engine, username, password, port)
	if command == "" {
		return false, fmt.Errorf("no primary check command for engine %q", engine)
	}

	req := c.clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec")
	req.VersionedParams(&corev1.PodExecOptions{
		Container: "database",
		Command:   []string{"/bin/sh", "-c", command},
		Stdout:    true,
		Stderr:    true,
	}, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(c.restConfig, "POST", req.URL())
	if err != nil {
		return false, err
	}

	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr})
	// A non-zero exit code (command failed) means "not primary", not an error
	// worth surfacing - the caller just moves on to the next candidate pod.
	if err != nil {
		return false, nil
	}
	return true, nil
}

// primaryCheckCommand returns a shell command that exits 0 only when run on
// the current primary/master node of the given engine.
func primaryCheckCommand(engine dbaasv1.DatabaseEngine, username, password string, port int32) string {
	switch engine {
	case dbaasv1.DatabaseEnginePostgres:
		// The bitnami postgresql-repmgr superuser account is always named
		// "postgres" regardless of SuperuserSecretRef.UsernameKey.
		return fmt.Sprintf(
			`PGPASSWORD=%s psql -h 127.0.0.1 -p %d -U postgres -tAc "SELECT NOT pg_is_in_recovery();" | grep -q '^t$'`,
			shellQuote(password), port,
		)
	case dbaasv1.DatabaseEngineMySQL:
		// The bitnami mysql superuser is always "root" (MYSQL_ROOT_PASSWORD);
		// SuperuserSecretRef.UsernameKey is not used for MySQL HA.
		return fmt.Sprintf(
			`test -z "$(mysql -h 127.0.0.1 -P %d -uroot -p%s -N -e 'SHOW REPLICA STATUS\G' 2>/dev/null)"`,
			port, shellQuote(password),
		)
	case dbaasv1.DatabaseEngineMongoDB:
		uri := fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/admin?directConnection=true", username, password, port)
		return fmt.Sprintf(
			`mongosh --quiet %s --eval "db.hello().isWritablePrimary" | grep -q true`,
			shellQuote(uri),
		)
	default:
		return ""
	}
}

// shellQuote wraps s in single quotes for safe interpolation into a POSIX
// shell command, escaping any embedded single quotes.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// detectPrimaryOrdinal returns the StatefulSet pod ordinal currently acting
// as primary among 0..replicas-1. When no pod can be confirmed primary (e.g.
// mid-election or a transient exec failure on every candidate), it falls
// back to the last known primary recorded in dbi.Status.PrimaryPod, and
// finally to ordinal 0 for the initial bootstrap case - this avoids flapping
// the primary Service to an invalid selector.
func (r *DatabaseInstanceReconciler) detectPrimaryOrdinal(ctx context.Context, dbi *dbaasv1.DatabaseInstance, engine dbaasv1.DatabaseEngine, username, password string, port, replicas int32) int32 {
	if r.PrimaryChecker != nil {
		for ordinal := int32(0); ordinal < replicas; ordinal++ {
			podName := fmt.Sprintf("%s-%d", dbi.Name, ordinal)
			primary, err := r.PrimaryChecker.IsPrimary(ctx, dbi.Namespace, podName, engine, username, password, port)
			if err == nil && primary {
				return ordinal
			}
		}
	}

	if ordinal, ok := ordinalFromPodName(dbi.Name, dbi.Status.PrimaryPod); ok && ordinal < replicas {
		return ordinal
	}

	return 0
}

// ordinalFromPodName extracts the StatefulSet ordinal from a pod name of the
// form "<instanceName>-<ordinal>".
func ordinalFromPodName(instanceName, podName string) (int32, bool) {
	prefix := instanceName + "-"
	if podName == "" || !strings.HasPrefix(podName, prefix) {
		return 0, false
	}
	ordinal, err := strconv.ParseInt(strings.TrimPrefix(podName, prefix), 10, 32)
	if err != nil || ordinal < 0 {
		return 0, false
	}
	return int32(ordinal), true
}
