# Examples

Run these commands from the repository root. The examples send restart requests by
default. Enable [dry-run mode](#dry-run-mode) before starting if you want to preview
the decisions.

## Local binary

```sh
go run ./cmd/kafka-connect-healer \
  --config=examples/application.yaml \
  --connect-clusters=examples/connect-clusters.yaml
```

This expects Kafka Connect at `localhost:8083`. To explore the API without polling:

```sh
go run ./cmd/kafka-connect-healer \
  --config=examples/application.yaml \
  --connect-clusters=examples/empty-clusters.yaml
```

The API listens on all interfaces, not only localhost. The example disables API
authentication; use it only on a trusted development machine/network. Credentials
belong in separate, untracked Secret overlay files, not these examples. See the
[configuration and authentication documentation](../README.md#configuration-api).

## Dry-run mode

To preview restart decisions at startup, uncomment `dryRun: true` for the cluster
in `connect-clusters.yaml` or `kubernetes/connect-clusters.yaml`. Set
`loggingConfig.level` to `DEBUG` in the corresponding `application.yaml`.
Look for `dry_run=true` in the logs. The decision explains why each failed target
would be restarted or skipped.

For a running local instance, enable dry-run mode and DEBUG logging through the
control API. The next poll uses the new mode.

```sh
curl -fsS -X PATCH http://localhost:8080/clusters/local/config \
  -H 'Content-Type: application/json' \
  -d '{"dryRun":true}'
curl -fsS -X PATCH http://localhost:8080/config \
  -H 'Content-Type: application/json' \
  -d '{"loggingConfig":{"level":"DEBUG"}}'
curl -fsS http://localhost:8080/clusters
```

For Kubernetes, use `production` in the request path after port-forwarding and
view logs with `kubectl logs -f deployment/kafka-connect-healer`. To resume
automatic restarts, send `{"dryRun":false}` to the same cluster config endpoint. Keep the
setting in the cluster YAML to apply it on every startup.

## Restart exclusions

Enable the optional `exclusions` block in the cluster YAML to apply exclusions
at startup. Replace the example entries with the connector names or configured
`connector.class` values from your cluster. Either list can match. A match
suppresses automatic restarts for the connector and its tasks while polling
continues. Set `tls.https: true` and use the Kafka Connect HTTPS port before
adding any classes. A name-only list works with the HTTP settings in the examples.

For a temporary exclusion in the running `local` cluster, replace its name list
through the control API and inspect the effective configuration.

```sh
curl -fsS -X PATCH http://localhost:8080/clusters/local/config \
  -H 'Content-Type: application/json' \
  -d '{"exclusions":{"names":["orders-cdc"]}}'
curl -fsS http://localhost:8080/clusters
```

For Kubernetes, use `production` in the request path after port-forwarding.
When you finish maintenance, send the names you still want to exclude, or send
`{"exclusions":{"names":[]}}` to clear the name list. A connector can still match a class
exclusion. Runtime updates take effect on the next poll and last until process
restart. Keep exclusions in the cluster YAML to apply them on every startup.
See [the cluster configuration API](../README.md#cluster-management) for the full request format.

## Kubernetes

Edit `kubernetes/connect-clusters.yaml` to use your Kafka Connect Service hostname.
The Deployment uses `ghcr.io/entropic-works/kafka-connect-healer:0.0.5`, with
unauthenticated health probes on port 8081.
To use dry-run mode or restart exclusions, set the Deployment image to a release
that supports those settings or to an [image built from this checkout](../README.md#docker).

```sh
kubectl kustomize examples/kubernetes
kubectl apply -k examples/kubernetes
kubectl rollout status deployment/kafka-connect-healer
kubectl port-forward deployment/kafka-connect-healer 8080:8080 8081:8081
```

Then access the control API at `http://localhost:8080` and health probes at
`http://localhost:8081/livez` and `http://localhost:8081/readyz`.
No Service or Ingress is created. This does not
isolate the pod's unauthenticated API from other pods: use network policy and enable
API Basic Auth via a Secret overlay before sharing access. Basic Auth requires TLS
termination at a trusted proxy/Ingress when requests traverse an untrusted network.
Kafka Connect Basic Auth also supports HTTP, with an explicit warning that credentials
are sent without transport encryption. Use `tls.https: true` or protect that connection
through your deployment's network infrastructure.

For endpoints signed by a private corporate CA, follow the [corporate CA deployment
guide](../docs/CORPORATE_CA.md) to mount a trust bundle while keeping TLS verification enabled.

Kustomize generates a hashed ConfigMap name. Applying changes to either configuration
file replaces the pod; one replica and `Recreate` avoid overlapping pollers during
updates. Runtime API changes are not persisted, and backoff history resets on restart.
Resource settings are starting points, not capacity guarantees. The Deployment uses
unauthenticated HTTP probes on port 8081: `/livez` checks HTTP liveness every ten
seconds, and `/readyz` checks application readiness every five seconds. Readiness
fails while the control API on port 8080 is unavailable or when shutdown begins.
Empty cluster configurations and Kafka Connect outages
do not fail these probes; they do not measure polling or remediation success.
