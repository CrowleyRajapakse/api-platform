# Backup: Global Backends integration tests #4534 before the 2026-12-10 review changes

This branch keeps wso2/api-platform#4534 as it was at `32d1f6a8d`, before the changes the
reviewers asked for after the demo on 2026-12-10. It is not meant to be merged. Use it to see or
restore the scenarios the PR used to run.

## Why

- Choosing a Backend per request (`backendExpression`, `availableBackends`, `onNoMatch`,
  `backendKeyExpression`) is no longer part of the built-in dynamic-endpoint policy. It moved to
  a custom policy, `dynamic-backend-router` (see the `backup/dynamic-backend-router` branch of
  wso2/gateway-controllers).
- An API whose `upstream.main.ref` names a missing Backend is now refused with 400, instead of
  deploying with a `BACKEND_NOT_FOUND` warning and answering 503.

## What was removed or changed

All paths are under `tests/framework/`.

- `suites/it/features/gateway/core/backend_management.feature`
  - GWBE-006: its `/control` operation chose the Backend through `backendExpression`; it is now a
    second API with `targetUpstream`.
  - GWBE-007 (removed): routing by `backendExpression` over a header to a Backend created after
    the API, limited by an `availableBackends` name pattern, with `onNoMatch: reject`.
  - GWBE-008: the requests through a templated Backend with `backendKeyExpression` (env DEV and
    prod reaching `env-dev.testbench` and `env-prod.testbench`, a client host header ignored, a key
    with no DNS name, a dotted key, no key). The save-time template checks stay.
  - GWBE-009 (positive control, removed): "Where private networks are allowed, the same templated
    Backend request reaches the host its key expands to".
  - GWBE-010: deployed the API first with a `BACKEND_NOT_FOUND` warning and 503; now 400 first.
  - GWBE-012: the `backendExpression` example row.
- `suites/it/features/gateway/core/backend_templated_access_control.feature`
  - GWBE-009: the request-time checks (a key expanding to a denied host, to a name that doesn't
    resolve, and to a name that resolves only to a private address, with the router's
    `dns_address_filter_out` counter). The save-time refusals stay.
  - GWBE-011 (removed): a templated Backend chosen by `backendExpression` gets the policy's own
    503 for a key whose host is refused.
- `core/catalog/overlays/backend-access-control.toml`: the denied host `env-admin.testbench`.
- Extra network aliases for a component, used only to give the testbench the host names
  `env-dev.testbench` and `env-prod.testbench`: `core/catalog/testbench/definition.go`
  (`TemplatedHosts`), `core/components/types.go` (`ExtraAliases`), `core/components/registry.go`
  and `validate.go` (alias checks), `core/runtime/container.go` (`networkAliases`),
  `core/topology/load.go` (no replicas with extra aliases), and their tests in
  `core/components/components_test.go`, `core/runtime/runtime_test.go` and
  `core/topology/topology_test.go`.
- `scenarios/on-prem/GWBE.yaml`: the entries and titles for the above.

## Restoring

    git checkout backup/gb-4534-expression-routing -- <path>
