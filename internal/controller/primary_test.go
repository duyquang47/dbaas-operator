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
	"context"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dbaasv1 "github.com/duyquang47/dbaas-operator-ha/api/v1"
)

// stubPrimaryChecker reports the pod at primaryOrdinal as primary; all
// others as not-primary. When primaryOrdinal is negative, no pod is ever
// reported primary (simulates mid-election / total exec failure).
type stubPrimaryChecker struct {
	primaryOrdinal int32
}

func (s stubPrimaryChecker) IsPrimary(_ context.Context, _, podName string, _ dbaasv1.DatabaseEngine, _, _ string, _ int32) (bool, error) {
	if s.primaryOrdinal < 0 {
		return false, nil
	}
	return podName == fmt.Sprintf("test-%d", s.primaryOrdinal), nil
}

func TestDetectPrimaryOrdinal(t *testing.T) {
	dbi := &dbaasv1.DatabaseInstance{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "default"},
	}

	t.Run("normal detection finds the primary ordinal", func(t *testing.T) {
		r := &DatabaseInstanceReconciler{PrimaryChecker: stubPrimaryChecker{primaryOrdinal: 2}}
		got := r.detectPrimaryOrdinal(context.Background(), dbi, dbaasv1.DatabaseEnginePostgres, "postgres", "pw", 5432, 3)
		if got != 2 {
			t.Fatalf("expected ordinal 2, got %d", got)
		}
	})

	t.Run("falls back to last known primary when detection is inconclusive", func(t *testing.T) {
		withStatus := dbi.DeepCopy()
		withStatus.Status.PrimaryPod = "test-1"
		r := &DatabaseInstanceReconciler{PrimaryChecker: stubPrimaryChecker{primaryOrdinal: -1}}
		got := r.detectPrimaryOrdinal(context.Background(), withStatus, dbaasv1.DatabaseEnginePostgres, "postgres", "pw", 5432, 3)
		if got != 1 {
			t.Fatalf("expected fallback ordinal 1, got %d", got)
		}
	})

	t.Run("falls back to ordinal 0 on first-ever bootstrap", func(t *testing.T) {
		r := &DatabaseInstanceReconciler{PrimaryChecker: stubPrimaryChecker{primaryOrdinal: -1}}
		got := r.detectPrimaryOrdinal(context.Background(), dbi, dbaasv1.DatabaseEnginePostgres, "postgres", "pw", 5432, 3)
		if got != 0 {
			t.Fatalf("expected fallback ordinal 0, got %d", got)
		}
	})

	t.Run("ignores a stale last-known primary ordinal outside the current replica count", func(t *testing.T) {
		withStatus := dbi.DeepCopy()
		withStatus.Status.PrimaryPod = "test-5"
		r := &DatabaseInstanceReconciler{PrimaryChecker: stubPrimaryChecker{primaryOrdinal: -1}}
		got := r.detectPrimaryOrdinal(context.Background(), withStatus, dbaasv1.DatabaseEnginePostgres, "postgres", "pw", 5432, 3)
		if got != 0 {
			t.Fatalf("expected fallback ordinal 0, got %d", got)
		}
	})

	t.Run("nil PrimaryChecker falls back without panicking", func(t *testing.T) {
		r := &DatabaseInstanceReconciler{}
		got := r.detectPrimaryOrdinal(context.Background(), dbi, dbaasv1.DatabaseEnginePostgres, "postgres", "pw", 5432, 3)
		if got != 0 {
			t.Fatalf("expected fallback ordinal 0, got %d", got)
		}
	})
}

func TestOrdinalFromPodName(t *testing.T) {
	cases := []struct {
		name         string
		instanceName string
		podName      string
		wantOrdinal  int32
		wantOK       bool
	}{
		{"valid", "pg", "pg-2", 2, true},
		{"empty pod name", "pg", "", 0, false},
		{"wrong prefix", "pg", "other-2", 0, false},
		{"non numeric suffix", "pg", "pg-x", 0, false},
		{"negative ordinal", "pg", "pg--1", 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ordinal, ok := ordinalFromPodName(tc.instanceName, tc.podName)
			if ok != tc.wantOK || ordinal != tc.wantOrdinal {
				t.Fatalf("ordinalFromPodName(%q, %q) = (%d, %v), want (%d, %v)", tc.instanceName, tc.podName, ordinal, ok, tc.wantOrdinal, tc.wantOK)
			}
		})
	}
}
