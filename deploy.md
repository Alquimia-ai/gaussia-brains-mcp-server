# Deploy Gaussia Brains MCP Server to EKS

This guide uses the `scripts/deploy-eks.sh` helper to deploy the server to an
EKS cluster with **in-process (local) embeddings enabled by default**.

The default model is:

```text
sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2
```

It runs inside each pod, so no external embeddings API is required.

## Prerequisites

- `docker` installed (only if you use `--build`).
- `kubectl` installed and able to reach the cluster (or use `--cluster`).
- `aws` CLI installed and authenticated.
- An ECR repository created in your AWS account.

## 1. Set required variables

```bash
export AWS_REGION=us-east-1
export IMAGE_REPO=123456789012.dkr.ecr.us-east-1.amazonaws.com/gaussia-brains-mcp-server
```

Optionally set the cluster name so the script updates `~/.kube/config`:

```bash
export EKS_CLUSTER=my-cluster
```

## 2. Build and deploy (recommended)

This builds the Docker image with the `[local-embeddings]` extra, downloads the
sentence-transformers model weights into the image, pushes it to ECR, and deploys
to the cluster.

```bash
./scripts/deploy-eks.sh --build
```

The image tag defaults to the current short git SHA. To pin a different tag:

```bash
./scripts/deploy-eks.sh --build --tag 0.2.0
```

### Build output

You should see a line like:

```text
==> Building image 123456789012.dkr.ecr.us-east-1.amazonaws.com/gaussia-brains-mcp-server:<sha>
    with LOCAL_EMBEDDINGS=true, EMBEDDINGS_MODEL=sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2
```

## 3. What the script configures

The script applies the manifests in `k8s/base` through a temporary Kustomize
overlay. When `LOCAL_EMBEDDINGS=true` (the default), it patches the shared
ConfigMap with:

```yaml
GBMS_EMBEDDINGS_MODE: local
GBMS_EMBEDDINGS_MODEL: sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2
GBMS_EMBEDDINGS_CACHE_DIR: /models
```

These values match the model weights baked into the image at `/models`.

## 4. Required post-deploy configuration

The script prints a checklist at the end. For a typical in-memory deployment,
you **must** complete at least the auth configuration. Embeddings need no API
key because the model runs locally.

### 4.1 Configure auth issuers

Edit the ConfigMap and set `GBMS_AUTH_ISSUERS` to a JSON list for your OIDC issuer:

```bash
kubectl -n alquimia-platform edit configmap gaussia-brains-mcp-server
```

Example for Keycloak:

```yaml
GBMS_AUTH_ISSUERS: |
  [{"issuer": "https://sso.example.com/realms/alquimia",
    "claims": {"roles": ["realm_access.roles"]},
    "role_scopes": {"brain-reader":    ["brains:read"],
                    "brain-catalog":   ["brains:catalog"],
                    "brain-publisher": ["brains:publish"],
                    "brain-writer":    ["brains:write", "brains:catalog", "brains:read"]}}]
```

For a test environment without auth, set both `GBMS_AUTH_ENABLED=false` and
`GBMS_ALLOW_INSECURE_DEV=true` in an overlay or patch.

### 4.2 Registry credentials (if the registry is private or the writer pushes)

```bash
kubectl -n alquimia-platform create secret generic gaussia-brains-mcp-server \
  --from-literal=GBMS_REGISTRY_USERNAME=<username> \
  --from-literal=GBMS_REGISTRY_PASSWORD=<password>
```

## 5. Verify the deployment

```bash
kubectl -n alquimia-platform get pods
kubectl -n alquimia-platform logs -l app.kubernetes.io/name=gaussia-brains-mcp-server --tail=100
```

Wait for the writer and read-replica rollouts:

```bash
kubectl -n alquimia-platform rollout status deployment/gaussia-brains-mcp-server --timeout=300s
kubectl -n alquimia-platform rollout status deployment/gaussia-brains-mcp-server-read --timeout=300s
```

## 6. Using a different model

Override the model before building:

```bash
export EMBEDDINGS_MODEL=sentence-transformers/another-model
./scripts/deploy-eks.sh --build
```

The new model name is used both as the Docker build arg and in the runtime
ConfigMap patch.

## 7. Using an OpenAI-compatible backend instead

If you prefer an external embeddings service, disable local embeddings:

```bash
./scripts/deploy-eks.sh --build --no-local-embeddings
```

Then patch the ConfigMap to set `GBMS_EMBEDDINGS_URL`, `GBMS_EMBEDDINGS_MODEL`
and add `GBMS_EMBEDDINGS_API_KEY` to the Secret:

```bash
kubectl -n alquimia-platform edit configmap gaussia-brains-mcp-server
kubectl -n alquimia-platform patch secret gaussia-brains-mcp-server --type merge -p \
  '{"stringData":{"GBMS_EMBEDDINGS_API_KEY":"<key>"}}'
```

## 8. Notes

- The writer Deployment uses `strategy: Recreate`, so deploys cause a brief
  write outage. Read replicas keep serving MCP and discovery.
- The base image is `python:3.13-slim-bookworm` and runs as `USER nobody`.
- Model weights are cached at `/models` inside the image so pods do not reach
  Hugging Face at startup.
- For more details on the manifests, see [`k8s/README.md`](k8s/README.md).
