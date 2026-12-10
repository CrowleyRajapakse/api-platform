# Backup: Global Backends #4265 before the 2026-12-10 review changes

This branch keeps wso2/api-platform#4265 as it was at `484ecebd9`, before the changes the
reviewers asked for after the demo on 2026-12-10. It is not meant to be merged. Use it to see or
restore what the PR used to do.

## What changed in the PR, and why

**An API's own upstream naming a missing Backend.** Here, an API whose `upstream.main.ref` or
`upstream.sandbox.ref` named a Backend that didn't exist deployed with a `BACKEND_NOT_FOUND`
warning, and its requests got 503 until the Backend was created ("fails closed"). The reviewers
asked for the same behaviour as an unknown upstream definition, so the PR now refuses such an
API with 400 ("Referenced upstream definition '<name>' not found in upstreamDefinitions, and no
Backend named '<name>' exists"). A ref to a templated Backend still deploys, with the
`BACKEND_TEMPLATED` warning.

- `gateway/gateway-controller/pkg/config/api_validator.go`: here, a ref that named no upstream
  definition was accepted and left to the Backend warnings.
- `gateway/gateway-controller/pkg/backend/service.go`: `WarningBackendNotFound` and the
  `BACKEND_NOT_FOUND` warning in `UpstreamWarnings`.
- `gateway/gateway-controller/api/management-openapi.yaml`: `BACKEND_NOT_FOUND` in the warning
  enum, and descriptions saying an API may be deployed before its Backend.
- Tests: `pkg/backend/backend_test.go` (`TestService_UpstreamWarnings`),
  `pkg/api/handlers/rest_api_backend_warnings_test.go`, `pkg/config/validator_test.go`
  (`TestValidateUpstreamRef_RefNotFound` and `_NoDefinitions` expected acceptance).
- Integration tests: `tests/framework/suites/it/features/gateway/routes/sandbox_routing.feature`
  (the two `@upstream-ref-backend-current` scenarios: deploy with a warning, then 503, then the
  Backend), and the runner split in `tests/framework/suites/it/blocks/gateway.yaml` and
  `tests/framework/scenarios/on-prem/SVR.yaml` that ran them only on newer gateways.

**Per-request routing by expression becomes a custom policy.** The built-in dynamic-endpoint
policy keeps only `targetUpstream`. Choosing a Backend per request (`backendExpression`,
`availableBackends`, `onNoMatch`, `backendKeyExpression`) moved to a custom policy,
`dynamic-backend-router` (see the `backup/dynamic-backend-router` branch of
wso2/gateway-controllers). The gateway, policy engine and SDK still support it: the
`x-choreolabs-backend-routing: expression` annotation, cluster-header routing and templated keys
are unchanged. Only wording changed:

- `docs/gateway/error-codes.md`: the paragraph on dynamic-endpoint's own 503 and fault `960006`
  (`onNoMatch`, `backendExpression`, `availableBackends`) and the `availableBackends` mentions
  under `905008`.
- Comments naming dynamic-endpoint's expression parameters: `pkg/backend/service.go` (`Delete`),
  `pkg/config/backend_routing.go`, `pkg/models/stored_config.go` (`KindBackend`) and the policy
  engine's `internal/kernel/execution_context.go`.
- Controller tests whose made-up "dynamic-endpoint v1.1.0" definition had `backendExpression`:
  `pkg/backend/backend_test.go`, `pkg/config/backend_validator_test.go` and
  `pkg/transform/backend_routing_test.go` now split it into dynamic-endpoint (targetUpstream only)
  and dynamic-backend-router (with the expression).

## Restoring

This branch is based on an older main than the PR, so restore single files rather than merging:

    git checkout backup/gb-4265-expression-routing -- <path>
