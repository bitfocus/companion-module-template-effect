# Companion Effect module conventions

Use Node 26 and the Yarn version pinned in the package. Run `yarn check`, `yarn check:effect`, `yarn package` and `yarn companion-module-check` before handing back changes. Review diagnostics even when the exit code is zero.

The [README](README.md) explains the API. These are the rules for changing the code.

## Module code

- Start with the schemas, then implement the behavior.
- Keep `src/main.ts` a plain description of the module, without `function*`. Keep `function*` and `Effect.fn` for small pieces of logic with several steps.
- Import the public interface from `src/module-api/index.ts`.

### Domains

- Keep a domain's actions, feedbacks, variables, presets and reactions in one file under `src/domains`.
- Describe it with `Domain.make`. If it needs services or state, make it an Effect that asks for them and returns that. List it under `domains` in `src/main.ts`.
- Write each control once with `Action.make`, `Feedback.make` or `Value.make`, with its options and behavior together. Give it a name in PascalCase, and use it in presets through `with`. Never change a published ID.
- Create variables with `Variables.make(schema)`, return them, and let them hold the state they show. Change them with `update`. Choose a `Send` strategy for values that change often.
- A feedback is a subscription. Give `when` and `from` a stream of the state they show, and never tell Companion to check them by hand. Use a source that starts with its current value. Keep state with many keys in a `LiveMap`, so a button follows only its own. Use `Live.from` when the first value has to be fetched.
- When the device decides what exists, give `choices`, `variables` and `presets` a stream, and write each action and feedback once. Use a stream of `actions` or `feedbacks` only when the device decides which of those there are. Keep these streams to what the device has. Show what it is doing with a stream as the `value` of `Variable.make`, and in feedbacks.

### Settings

- Generate the config schema in one synchronous `BaseConfig` Effect using `Field`. Derive the decoded type from the Effect. Read prior values through `Module.currentConfig`.
- Create the live service with `Module.configValues(BaseConfig)`. Effects that need settings ask for it themselves: `ConfigValues.read(...)` for a value now, `ConfigValues.select(...)` to follow one.
- Save stable discovery data with `settings.update` and `Field.stored`. Keep secrets in `Field.secret`, and high-frequency values in memory.

### Sessions

- Describe the remote once with `Session.Service`: how to connect, how to log in, and the incoming and outgoing schemas. Keep other behavior in domains, and let each domain handle the messages it owns.
- Read settings inside `connect`, `login` and `dependsOn` with `ConfigValues.read(...)`. List what the login depends on in `dependsOn`.
- Follow a value that needs a subscription with `RemoteSession.subscription`.
- List domains under `domains` by default, so they stay editable while the remote is offline. Use `RemoteSession.send` and the others in them.
- Give a domain to `RemoteSession.whileConnected` only when it means nothing without a connection. It asks for the session with `yield* RemoteSession`.

### Effect

- Use `Context.Service` with an explicit shape for other services, with a `static readonly layer`. Use layers only for services that tests can replace. Domains and sessions are not layers.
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
