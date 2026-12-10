# Deploying to alquimia-code (EKS, us-west-2)

Runbook for rolling a new image of gaussia-brains-mcp-server into the `alquimia-platform`
namespace with this overlay. Steps 1–6 are the deploy; step 7 is only for turning auth on.

## 0. Prerequisites

```bash
aws eks update-kubeconfig --region us-west-2 --name <alquimia-code cluster>
kubectl -n alquimia-platform get secret \
  alquimia-dockerhub-pull gaussia-brains-mcp-server-registries oras-registry-tls
```

All three Secrets must exist (pull secret, per-registry `.dockerconfigjson`, oras-registry CA).

## 1. Get a clean image from CI

Publishing a GitHub release `vX.Y.Z` builds `docker.io/alquimiaai/gaussia-brains-mcp-server:X.Y.Z-local-cpu`
(a push to `main` builds `latest-local-cpu`). The image is pushed **before** the Grype scan
runs, so a red run still leaves an image behind: only deploy a tag whose run is green.

```bash
gh run list --workflow "Docker build, scan & push" --limit 3
```

Images are built from `uv.lock` (`uv sync --frozen`), so a tag contains exactly the
dependency versions CI tested.

## 2. Pin the tag

In `kustomization.yaml`, set **both** `images:` entries to the release tag:

```yaml
    newTag: "X.Y.Z-local-cpu"
```

Do not deploy the plain `X.Y.Z` tag here: it has no sentence-transformers, and
`GBMS_EMBEDDINGS_MODE=local` fails at startup with `LocalEmbeddingsError`.

## 3. Configuration added in this version

Add to `configmap.yaml`:

```yaml
  # Origin of the MCP links the catalog returns: send agents to the read replicas.
  GBMS_PUBLIC_BASE_URL: http://gaussia-brains-mcp-server-read.alquimia-platform.svc.cluster.local:8000
```

Defaults that need no change: `GBMS_MCP_MAX_BRAINS=64`, `GBMS_ACTOR_REQUIRE_VERIFIED_EMAIL=true`.
The base now ships a Keycloak `GBMS_AUTH_ISSUERS` entry; it is ignored while auth is off here.

## 4. Review and apply

```bash
kubectl diff  -k k8s/overlays/alquimia-code
kubectl apply -k k8s/overlays/alquimia-code
kubectl -n alquimia-platform rollout status deploy/gaussia-brains-mcp-server --timeout=300s
kubectl -n alquimia-platform rollout status deploy/gaussia-brains-mcp-server-read --timeout=300s
```

The writer uses `Recreate`: lifecycle writes fail for the ~30 s it is down. Read replicas
(MCP, discovery) keep serving. Jobs cut off by the restart report `error.code: interrupted`.

## 5. Verify

```bash
kubectl -n alquimia-platform get pods -l alquimia.ai/component=brains-mcp
kubectl -n alquimia-platform logs deploy/gaussia-brains-mcp-server --tail=50   # no startup problems
kubectl -n alquimia-platform port-forward svc/gaussia-brains-mcp-server-read 8000 &
curl -si localhost:8000/healthz | grep -i x-gbms-role       # reader
curl -s 'localhost:8000/v1/brains?limit=5' | jq '.entries[].mcp'  # links use GBMS_PUBLIC_BASE_URL
```

Repeat the `healthz` check against `svc/gaussia-brains-mcp-server` and expect `writer`.

## 6. Consumers

| Consumer | Setting |
|---|---|
| Studio / runtime (MCP) | `BRAINS_MCP_BASE_URL=http://gaussia-brains-mcp-server-read.alquimia-platform.svc.cluster.local:8000` |
| Ledger / alquimia-code (lifecycle writes, `/v1/jobs`, browsing unpushed brains) | `http://gaussia-brains-mcp-server.alquimia-platform.svc.cluster.local:8000` (the writer) |
| Agentspace egress allow-list | the read service host above |
| `networkpolicy.yaml` | add the namespace of any consumer outside `alquimia-platform` / `alquimia-trials`, or of the ingress controller |

## 7. Optional: turn auth on

**Keycloak** (realm the cluster uses; the base trusts `https://auth.alquimia.ai/realms/production`):

1. Create client `alquimia-brains` (bearer-only), client roles `brain-reader`, `brain-writer`,
   `brain-publisher`, `brain-admin`. Realm role `platform-admin` already maps to admin.
2. On every calling client (Studio/Ledger, `alquimia-cli`, alquimia-code, the runtime's service
   account), add an `oidc-audience-mapper`: included client audience `alquimia-brains`,
   access token only.
3. Assign roles: Ledger users → `brain-writer` (and `email_verified=true`, or writes are
   attributed to `auth.alquimia.ai/<sub>`); runtime service account → `brain-reader`;
   operators → `brain-admin`.

**Overlay** (`configmap.yaml`): set `GBMS_AUTH_ENABLED: "true"`, `GBMS_ALLOW_INSECURE_DEV: "false"`,
and override `GBMS_AUTH_ISSUERS` if the realm differs. Pods must reach the issuer's JWKS.

**Runtime token**: the runtime sends the vault secret named by Studio's
`BRAINS_MCP_AUTH_SECRET_REF` as a static bearer token. Keycloak access tokens expire (5 min by
default), so confirm the runtime refreshes it (client credentials) or give its client a long
access-token lifespan, before enabling auth.

Check: `curl -si .../v1/brains` without a token answers `401` with a `WWW-Authenticate`
header pointing at `/.well-known/oauth-protected-resource` (`/healthz` stays open, for probes).

## Rollback

Restore the previous digest in `kustomization.yaml` and re-run step 4
(previous: `sha256:f4e0cd45a194706a809729bb9286b7b452966fdfa2352f0c5ddfbccd78f97902`).
