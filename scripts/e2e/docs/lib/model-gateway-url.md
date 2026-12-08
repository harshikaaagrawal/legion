# lib/model-gateway-url.sh

Prints `LEGION_E2E_MODEL_GATEWAY_URL`, the model gateway's Anthropic endpoint, once it is one a stage proof can use.
[`lib/install-model-gateway.sh`](./install-model-gateway.md#libinstall-model-gatewaysh) reads the variable through it.
The repository carries no default: the operator sets it to the `baseUrl` of the `anthropic` provider in their own gateway route (`~/.omp/agent/models.yml`).

```sh
gateway=$(bash scripts/e2e/lib/model-gateway-url.sh)
```

The URL is written into an Oh My Pi `models.yml` as one plain YAML scalar, so the helper exits 1 when the variable is unset, holds a character other than letters, digits and `:/._~-`, ends in a colon (which YAML reads as a mapping key), or is not an `https://` URL.
Its refusal names the variable on stderr and never prints the value, which names production infrastructure;
the scripts that use it print that the route comes from the variable, not the URL.
