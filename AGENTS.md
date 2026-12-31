# Companion Effect module conventions

Use Node 26 and the Yarn version pinned in the package. Run `yarn check`, `yarn check:effect`, `yarn package` and `yarn companion-module-check` before handing back changes. Review diagnostics even when the exit code is zero.

The [README](README.md) explains the API. These are the rules for changing the code.

## Module code

- Start with the schemas, then implement the behavior.
- Keep `make` in `src/main.ts` a plain description with `Effect.all`, without `function*`. Keep `function*` and `Effect.fn` for small pieces of logic with several steps.
- Import the public interface from `src/module-api/index.ts`.

### Domains

- Keep a domain's actions, feedbacks, variables, presets and reactions in one file under `src/domains`.
- Define it with `Domain.define(uses, build)`. List services and state in the first argument, and return everything else from a plain function in the second.
- Write each control once with `action`, `feedback` or `value`, with its options and behavior together.
- Create variables with `variables(schema)`, return them, and let them hold the state they show. Change them with `update`, and refresh the affected feedbacks after a successful change. Choose a `Send` strategy for values that change often.
- Use `Domain.dynamic` for discovered controls. Keep state, long-lived subscriptions and frequent value updates outside its builder.

### Settings

- Generate the config schema in one synchronous `BaseConfig` Effect using `Field`. Derive the decoded type from the Effect. Read prior values through `Module.currentConfig`.
- Create the live service with `Module.configValues(BaseConfig)`, and read only the fields that matter with `ConfigValues.select(...)`.
- Save stable discovery data with `settings.update` and `Field.stored`. Keep secrets in `Field.secret`, and high-frequency values in memory.

### Devices and connections

- Declare a device's incoming and outgoing schemas with `Rpc.Service` in `src/device.ts`, and keep behavior out of it. Provide it with `Device.provide`. Let each domain handle the messages it owns.
- Select everything a connection depends on in `connectTo`, including credentials. Log in with `handshake`.
- Mount controls directly in `make`, so they stay editable while the device is offline. Use `whileConnected` only for work and values that belong to one connection. It must return before messages are delivered, so start long-running work with `Effect.forkScoped`.
- Read `CurrentConnection` when a session saves data that belongs to one address.

### Effect

- Use `Context.Service` with an explicit shape for other services. Provide one that holds resources with `Effect.provideServiceEffect`, because `Effect.provide(layer)` closes it when `make` returns.
- Use branded identifiers, tagged errors, exhaustive matching, `Duration` values, scoped fibers and typed retries. Keep pure calculations as functions.
- Validate external input before changing state. Preserve the order of concurrent actions.
- Log with Effect, using annotations. Keep secrets redacted, also in the messages of custom checks.
- Report a warning or failure with `ModuleStatus.create(Status.X)` in the scope it belongs to. Use `ModuleStatus.track` for something that moves between statuses.
- Append synchronous upgrade effects to `src/upgrades.ts`, and keep published indices stable. Migrations can read `UpgradeInput` and must run without live services.

## Adapter

- Keep the Companion SDK, callbacks, runtime execution and JSON conversion inside `src/module-api`. It must not import from the rest of `src`, so it can become a package.
- Export only what a module author needs. Tests can import internals from their own file.
- Acquire a supervisor for each independently managed connection.

## Tests

- Test a domain by running it with substitute services and calling its returned controls.
- Use the Effect test clock for time and fake transports for reconnection. Use `test/harness.ts` for whole modules and real servers. Leave generous margins when a test uses real time.
- Exercise the SDK adapter for callback cancellation, lifecycle, forms, logging and cleanup.
- Keep strict lint enabled on new files.
