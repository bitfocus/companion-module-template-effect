# Companion Effect module conventions

Use Node 26 and the Yarn version pinned in the package. Run `yarn check`, `yarn check:effect`, `yarn package` and `yarn companion-module-check` before handing back changes. Review diagnostics even when the exit code is zero.

## Module code

- Start with the schemas, then implement the contract with Effect. Keep a domain's actions, feedbacks, variables and presets in the same file under `src/domains`. Compose the instance in the exported `make` Effect function in `src/main.ts`. Use `Domain.define` for contracts and handlers, and `Domain.dynamic` for discovered controls. Use `Domain.mount` in `make` for persistent domains and in `Connection.mount(settings, { session, whileConnected })` for session-specific domains. Keep device state and long-lived subscriptions outside the dynamic builder. Derive controls from `settings.changes` or a device stream. Declare domain reactions as effects under `handlers` alongside actions and feedbacks. Use `Stream.changes` after selecting the fields that matter. Keep frequent value updates out of definition builders. Save stable discovery data with `settings.update` and `Field.stored`. Keep secrets in `Field.secret` and high-frequency values in memory.
- Import the public interface from `src/module-api/index.ts`. Keep the Companion SDK, callbacks, runtime execution and JSON conversion inside `src/module-api`. Generate the config schema in one synchronous `BaseConfig` Effect using `Field`. Read prior values through `Module.currentConfig` during generation. Derive the decoded type from the Effect. Create the live service with `Module.configValues(BaseConfig)`, register it as `config: ConfigValues` and read it with `yield* ConfigValues` in services and domains.
- Use `Context.Service` with an explicit shape. Acquire dependencies once in a static make effect and expose a layer. Supply shared services at the module level. Keep pure calculations as functions.
- Use named `Effect.fn` operations for reusable programs. Read dependencies with `yield*`, or use `Service.use` for a single call at a boundary. Use branded identifiers, tagged errors and exhaustive matching where appropriate.
- Validate external input before mutation. Publish variables and refresh the affected feedbacks after successful changes. Preserve ordering across concurrent actions.
- Use native Effect logging with annotations and spans. Keep secrets redacted. Use Effect durations, scoped fibers, typed retries and scoped acquisition and release. Share device services across domains. Acquire a supervisor for each independently managed connection. Use named `ModuleStatus` reports for warnings and failures. Clear a report when its condition resolves.
- Append synchronous upgrade effects to `src/upgrades.ts`. Keep published indices stable. Migrations can read `UpgradeInput` and must run without live services.

## Tests

Use substitute layers for service tests, the Effect test clock for time and fake transports for reconnection. Exercise the SDK adapter for callback cancellation, lifecycle, forms, logging and cleanup. Keep strict lint enabled on new files.
