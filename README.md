# dbaas-operator-ha

## Description
Kubernetes operator for provisioning `DatabaseInstance` resources in either `standalone` or `ha` mode.

Standalone mode keeps the same behavior as `dbaas-operator`: the operator creates one PVC, one Service, one StatefulSet replica, and one initialization Job for PostgreSQL, MySQL, or MongoDB.

HA mode supports PostgreSQL, MySQL, and MongoDB using images with built-in replication support. The operator creates a multi-replica StatefulSet with per-pod PVCs, a headless Service for replication discovery, a primary Service targeting the initial primary pod, and the same database/user initialization Job.

### HA images

The public `bitnami/*` image catalog was removed from Docker Hub in August 2025, so the HA defaults use the `bitnamilegacy/*` mirror with pinned, known-pullable tags:

| Engine | Default HA image |
| --- | --- |
| PostgreSQL | `bitnamilegacy/postgresql-repmgr:16.6.0-debian-12-r3` |
| MySQL | `bitnamilegacy/mysql:8.0.40-debian-12-r5` |
| MongoDB | `bitnamilegacy/mongodb:7.0.9-debian-12-r4` |

Note that the bitnami images are **not** tagged with bare major versions (e.g. `16`, `8.0`); only fully-qualified tags exist. You still only set `spec.version` to a major version and the operator maps it to the corresponding tag — see [Supported database versions](#supported-database-versions) for the full per-engine mapping. Use `spec.image` only to override with an exact tag or a different registry.

The `bitnamilegacy/*` mirror keeps thousands of historical tags (2500+ for `postgresql-repmgr` alone). To browse the full, current list of tags for any image:

```sh
# All tags for an image (most recent first)
curl -s 'https://hub.docker.com/v2/repositories/bitnamilegacy/postgresql-repmgr/tags?page_size=100' \
  | tr ',' '\n' | grep -oE '"name":"[0-9][^"]*"'

# Filter to a specific major version
curl -s 'https://hub.docker.com/v2/repositories/bitnamilegacy/mongodb/tags?page_size=100&name=7.0' \
  | tr ',' '\n' | grep -oE '"name":"7\.0[^"]*"'
```

> **`spec.image` override**: when set, it replaces the container image for both the database pods and the init Job, in `standalone` and `ha` mode. When empty, standalone uses the official `postgres`/`mysql`/`mongo` images tagged with `spec.version`, and HA maps `spec.version` to the matching `bitnamilegacy/*` tag (falling back to the defaults above for unrecognized versions).

> **Why only one pod appears if the image is wrong**: a StatefulSet uses `podManagementPolicy: OrderedReady` by default, so pod ordinal `N+1` is only created after pod `N` becomes Ready. If pod `0` cannot pull its image (e.g. a removed `bitnami/*` tag), it never becomes Ready and the remaining replicas are never created — you observe a single `ImagePullBackOff` pod instead of the full cluster.

The operator Deployment itself runs with two replicas and leader election enabled.

## Supported database versions

In **both modes you only set `spec.version` to a major version** — the operator resolves the right image:

- **Standalone mode** — `spec.version` is used directly as the tag of the official image (`postgres:<version>`, `mysql:<version>`, `mongo:<version>`). Any tag published by the official Docker Hub repository works.
- **HA mode** — `spec.version` is mapped to a known-pullable `bitnamilegacy/*` tag per engine (the tables below). Unrecognized versions fall back to the per-engine default (see [HA images](#ha-images)).
- **`spec.image`** is an optional advanced override that takes precedence over both, for an exact tag or a different registry.

The version column is what you put in `spec.version`; the HA column shows the image it resolves to.

### PostgreSQL

| `spec.version` | Standalone image | HA image (resolved) |
| --- | --- | --- |
| `13` | `postgres:13` | `bitnamilegacy/postgresql-repmgr:13.9.0-debian-11-r32` |
| `14` | `postgres:14` | `bitnamilegacy/postgresql-repmgr:14.9.0-debian-11-r57` |
| `15` | `postgres:15` | `bitnamilegacy/postgresql-repmgr:15.9.0-debian-12-r0` |
| `16` (default) | `postgres:16` | `bitnamilegacy/postgresql-repmgr:16.6.0-debian-12-r3` |
| `17` | `postgres:17` | `bitnamilegacy/postgresql-repmgr:17.6.0-debian-12-r2` |
| `18` | `postgres:18` | _(no HA tag — needs `spec.image`)_ |

### MySQL

| `spec.version` | Standalone image | HA image (resolved) |
| --- | --- | --- |
| `5.7` | `mysql:5.7` | `bitnamilegacy/mysql:5.7.43-debian-11-r73` |
| `8.0` (default) | `mysql:8.0` | `bitnamilegacy/mysql:8.0.40-debian-12-r5` |
| `8.4` | `mysql:8.4` | `bitnamilegacy/mysql:8.4.5-debian-12-r0` |
| `9` | `mysql:9` | _(no HA tag — needs `spec.image`)_ |

### MongoDB

| `spec.version` | Standalone image | HA image (resolved) |
| --- | --- | --- |
| `5.0` | `mongo:5.0` | `bitnamilegacy/mongodb:5.0.24-debian-11-r20` |
| `6.0` | `mongo:6.0` | `bitnamilegacy/mongodb:6.0.9-debian-11-r16` |
| `7.0` (default) | `mongo:7.0` | `bitnamilegacy/mongodb:7.0.15-debian-12-r2` |
| `8.0` | `mongo:8.0` | `bitnamilegacy/mongodb:8.0.13-debian-12-r0` |

The HA mapping pins a specific patch revision (`-rN`) per major version; newer revisions are published over time. To use a version not in the table (or a newer revision), set `spec.image` directly — use the `curl` snippets in [HA images](#ha-images) to find a tag:

```yaml
spec:
  mode: ha
  engine: postgres
  version: "17"     # enough on its own — resolves to 17.6.0-debian-12-r2
  # image: bitnamilegacy/postgresql-repmgr:17.6.0-debian-12-r2   # only to override
```

## DatabaseInstance Examples

Ready-to-apply manifests (Secrets + `DatabaseInstance` + a client Pod) live in two directories, one file per engine:

| Mode | Directory | Files |
| --- | --- | --- |
| Standalone | [`test-manifest-standalone/`](test-manifest-standalone) | `test_manifest_postgres.yaml`, `test_manifest_mysql.yaml`, `test_manifest_mongodb.yaml` |
| HA | [`test-manifest-ha/`](test-manifest-ha) | `test_manifest_postgres_ha.yaml`, `test_manifest_mysql_ha.yaml`, `test_manifest_mongodb_ha.yaml` |

Apply the case you want, for example:

```sh
# Standalone PostgreSQL
kubectl apply -f test-manifest-standalone/test_manifest_postgres.yaml

# HA PostgreSQL (3-node cluster)
kubectl apply -f test-manifest-ha/test_manifest_postgres.yaml
```

Change `spec.version` (and `spec.replicas` for HA) in the file to pick a different engine version or cluster size — see [Supported database versions](#supported-database-versions).

## HA failover

In `ha` mode the operator maintains a second Service (named after the `DatabaseInstance`, e.g. `postgres-ha-demo`) that always targets whichever pod is **currently** primary/master - not just pod ordinal 0. Every reconcile (and at least every 30s while `Running`), the operator execs a small engine-specific check into each candidate pod (`pg_is_in_recovery()` for PostgreSQL, `SHOW REPLICA STATUS` for MySQL, `db.hello().isWritablePrimary` for MongoDB) and repoints the Service selector at the pod that answers "I'm primary". `status.primaryPod` on the `DatabaseInstance` reflects the last detected primary, and is used as a fallback if detection is inconclusive (e.g. mid-election) so the Service is never flipped to an invalid selector.

Use the headless Service (`<name>-headless`) if you need to reach every member directly (e.g. read replicas, or a MongoDB client using a full `replicaSet=` connection string).

## Backup and restore

Two CRDs handle on-demand backup and restore, independent of `DatabaseInstance`:

- **`DatabaseBackup`** - dumps a `DatabaseInstance`'s data (`pg_dump`/`mysqldump`/`mongodump`, run as a Kubernetes Job) to either an S3-compatible bucket or an in-cluster PVC.
- **`DatabaseRestore`** - loads a completed `DatabaseBackup`'s dump back into a `DatabaseInstance` (`pg_restore`/`mysql`/`mongorestore`). This is destructive to the target database (existing objects with the same names are dropped/replaced) and is only ever triggered by creating a `DatabaseRestore` object - never automatically.

```yaml
apiVersion: dbaas.dbaas.io/v1
kind: DatabaseBackup
metadata:
  name: postgres-ha-demo-backup-1
spec:
  instanceRef: postgres-ha-demo   # DatabaseInstance in the same namespace
  storage:
    backend: pvc                  # or "s3"
    pvc:
      size: "2Gi"                 # operator creates a dedicated PVC when pvc.claimName is empty
---
apiVersion: dbaas.dbaas.io/v1
kind: DatabaseRestore
metadata:
  name: postgres-ha-demo-restore-1
spec:
  instanceRef: postgres-ha-demo
  backupRef: postgres-ha-demo-backup-1  # must be a Completed DatabaseBackup
```

For the `s3` backend, `spec.storage.s3` takes `endpoint` (omit for real AWS S3, set for MinIO/self-hosted), `region`, `bucket`, `prefix`, and `secretRef` pointing at a Secret with `accessKeyId`/`secretAccessKey` keys (override the key names via `secretRef.usernameKey`/`secretRef.passwordKey`). See [`config/samples/dbaas_v1_databasebackup.yaml`](config/samples/dbaas_v1_databasebackup.yaml) for a full example. Both CRDs report progress via `status.phase` (`Pending` → `Running` → `Completed`/`Failed`); a completed backup's `status.location` shows where the dump landed (`s3://bucket/prefix/name/dump.ext` or `pvc://claim/name/dump.ext`).

## Safe version upgrades

Changing `spec.version` directly on a `DatabaseInstance` just swaps the container image in place - fine for MySQL/MongoDB minor bumps, but **a PostgreSQL major-version binary refuses to start against an older-major data directory**, so an in-place major upgrade crash-loops the instance. The `DatabaseUpgrade` CRD does it safely instead, for all three engines:

1. **BackingUp** - dumps the instance via a `DatabaseBackup` (kept independent of the `DatabaseUpgrade` object, so it survives even if you later delete the upgrade record).
2. **Wiping** - deletes the instance's StatefulSet and PVC(s).
3. **Reprovisioning** - patches `spec.version`/`spec.image` to the target; the existing `DatabaseInstanceReconciler` reprovisions the instance from empty storage at the new version.
4. **Restoring** - loads the dump back in via a `DatabaseRestore`.

If reprovisioning gets stuck or the restore fails, the operator automatically rolls back: wipe again, patch back to the previous version, restore the **same** safety backup (always valid for that rollback, since it was dumped from exactly that version), and finish in `RolledBack` rather than `Completed`. The one failure mode that can't be auto-recovered is the rollback restore itself failing - that ends in `Failed` with `status.message` pointing at the safety backup for manual recovery; the dump is never deleted automatically.

```yaml
apiVersion: dbaas.dbaas.io/v1
kind: DatabaseUpgrade
metadata:
  name: postgres-ha-demo-upgrade-17
spec:
  instanceRef: postgres-ha-demo
  targetVersion: "17"
  backupStorage:
    backend: pvc
    pvc:
      size: "2Gi"
```

`status.phase` walks through `Pending` → `BackingUp` → `Wiping` → `Reprovisioning` → `Restoring` → `Completed` (or `RolledBack`/`Failed`); `status.rollingBack` is `true` while unwinding a failed upgrade, and `status.backupRef` names the safety `DatabaseBackup` throughout.

**HA note:** the same wipe/reprovision flow applies to `ha` instances (every per-ordinal PVC is wiped, then the cluster re-forms from scratch at the target version). This takes longer and drops HA redundancy for the duration of the upgrade.

## Getting Started

### Prerequisites
- go version v1.24.6+
- docker version 17.03+.
- kubectl version v1.11.3+.
- Access to a Kubernetes v1.11.3+ cluster.

### To Deploy on the cluster
**Build and push your image to the location specified by `IMG`:**

```sh
make docker-build docker-push IMG=<some-registry>/dbaas-operator-ha:tag
```

**NOTE:** This image ought to be published in the personal registry you specified.
And it is required to have access to pull the image from the working environment.
Make sure you have the proper permission to the registry if the above commands don’t work.

**Install the CRDs into the cluster:**

```sh
make install
```

**Deploy the Manager to the cluster with the image specified by `IMG`:**

```sh
make deploy IMG=<some-registry>/dbaas-operator-ha:tag
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

**Create instances of your solution**
You can apply the samples (examples) from the config/sample:

```sh
kubectl apply -k config/samples/
```

>**NOTE**: Ensure that the samples has default values to test it out.

### To Uninstall
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -k config/samples/
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

1. Build the installer for the image built and published in the registry:

```sh
make build-installer IMG=<some-registry>/dbaas-operator-ha:tag
```

**NOTE:** The makefile target mentioned above generates an 'install.yaml'
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without its
dependencies.

2. Using the installer

Users can just run 'kubectl apply -f <URL for YAML BUNDLE>' to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/dbaas-operator-ha/<tag or branch>/dist/install.yaml
```

### By providing a Helm Chart

1. Build the chart using the optional helm plugin

```sh
kubebuilder edit --plugins=helm/v2-alpha
```

2. See that a chart was generated under 'dist/chart', and users
can obtain this solution from there.

**NOTE:** If you change the project, you need to update the Helm Chart
using the same command above to sync the latest changes. Furthermore,
if you create webhooks, you need to use the above command with
the '--force' flag and manually ensure that any custom configuration
previously added to 'dist/chart/values.yaml' or 'dist/chart/manager/manager.yaml'
is manually re-applied afterwards.

## Contributing

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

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
