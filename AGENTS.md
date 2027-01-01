# Companion Effect module conventions

Use Node 26 and the Yarn version pinned in the package. Run `yarn check`, `yarn check:effect`, `yarn package` and `yarn companion-module-check` before handing back changes. Review diagnostics even when the exit code is zero.

The [README](README.md) explains the API. These are the rules for changing the code.

## Module code

- Start with the schemas, then implement the behavior.
- Keep `make` in `src/main.ts` a plain description with `Effect.all`, without `function*`. Keep `function*` and `Effect.fn` for small pieces of logic with several steps.
- Import the public interface from `src/module-api/index.ts`.

### Domains

- Keep a domain's actions, feedbacks, variables, presets and reactions in one file under `src/domains`.
- Describe it with `domain({ … })`. If it needs services or state, make it an Effect that asks for them and returns that.
- Write each control once with `action`, `feedback` or `value`, with its options and behavior together.
- Create variables with `variables(schema)`, return them, and let them hold the state they show. Change them with `update`. Choose a `Send` strategy for values that change often.
- A feedback is a subscription. Give `when` and `from` a stream of the state they show, and never tell Companion to check them by hand. Use a source that starts with its current value. Keep state with many keys in a `LiveMap`, so a button follows only its own. Use `Live.from` when the first value has to be fetched.
- Use `Domain.dynamic` for discovered controls. Keep state, long-lived subscriptions and frequent value updates outside its builder.

### Settings

- Generate the config schema in one synchronous `BaseConfig` Effect using `Field`. Derive the decoded type from the Effect. Read prior values through `Module.currentConfig`.
- Create the live service with `Module.configValues(BaseConfig)`. Effects that need settings ask for it themselves: `ConfigValues.read(...)` for a value now, `ConfigValues.select(...)` to follow one.
- Save stable discovery data with `settings.update` and `Field.stored`. Keep secrets in `Field.secret`, and high-frequency values in memory.

### Sessions

- Describe the remote once with `Rpc.Session`: how to connect, how to log in, and the incoming and outgoing schemas. Keep other behavior in domains, and let each domain handle the messages it owns.
- Read settings inside `connect`, `login` and `dependsOn` with `ConfigValues.read(...)`. List what the login depends on in `dependsOn`.
- Follow a value that needs a subscription with `RemoteSession.subscription`. Create it outside a `Domain.dynamic` builder, so a rebuild keeps it.
- Mount domains with `Domain.mount` by default, so they stay editable while the remote is offline. Use `RemoteSession.send` and the others in them.
- Give a domain to `Session.supervise` only when it means nothing without a connection. It asks for the session with `yield* RemoteSession`.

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

## Tests

- Test a domain by running it with substitute services and calling its returned controls.
- Use the Effect test clock for time and fake transports for reconnection. Use `test/harness.ts` for whole modules and real servers. Leave generous margins when a test uses real time.
- Exercise the SDK adapter for callback cancellation, lifecycle, forms, logging and cleanup.
- Keep strict lint enabled on new files.
