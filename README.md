# Companion Effect module template

A TypeScript starter for Bitfocus Companion using Effect 4. Build actions, feedbacks, variables and presets from the device you discover. The example keeps a counter and a source selector available offline. A third domain tracks remote activity for the lifetime of each WebSocket session.

## Try it

1. Install Node 26.13 or a newer 26.x release and Yarn 4. If your Node installation omits Corepack, run `npm install --global corepack` and `corepack enable`.
2. Put this project in its own subdirectory of your [Companion development folder](https://companion.free/for-developers/module-development/home/). Point the launcher at the parent directory. Use a Companion build with the Node 26 runtime.
3. Run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter**. Set the target to 3, leave the URL empty and drag the **Count up** and **Reset count** presets onto buttons. Press **Count up** three times to see it turn green.

Set **Manual source count** to 4 for an offline source selector. Switch back to 0 to discover sources automatically.

To exercise the counter and activity domains, connect a trusted WebSocket server and send `{"amount":2}` followed by `{"amount":3}`. Starting at zero, the counter shows 5. **Clear remote activity** shows two updates and a last amount of 3. Press it to clear the activity history while keeping the count. See [the connection help](companion/HELP.md).

## Where to write code

[main.ts](src/main.ts) exports a named Effect function. Companion runs it once per instance. Its `Settings<BaseConfig>` argument gives the connection and domains a shared view of user edits and device reports.

```ts
export const make = Effect.fn('Example.make')(
	function* (settings: Settings<BaseConfig>) {
		const feed = yield* Feed
		yield* Domain.mount([sources, counter(settings)])
		const connection = yield* Connection.make({
			whileConnected: Domain.mount([activity]),
		})
		return {
			configure: (config: BaseConfig) => connection.replace(feed.connection(config)),
			invalidConfig: connection.stop,
		}
	},
	(setup, settings) => Effect.provideServiceEffect(setup, Feed, Feed.make(settings)),
)

export default Module.define({ config: BaseConfig, upgrades, make })
```

Import [the public module API](src/module-api/index.ts) and Effect in your code. For modules that only need lifecycle hooks, return those directly. An Effect value such as `make: Domain.mount([localControls])` also works. The form and upgrade scripts are available before startup.

- [config.ts](src/config.ts) defines `BaseConfig`, the Effect that generates the configuration schema. Every domain shares its inferred type.
- [sources.ts](src/domains/sources.ts) builds controls from the source inventory in `feed.sources`. It owns the selection for the lifetime of the instance.
- [feed.ts](src/feed.ts) decodes each packet once. Discovery updates the settings, and increments go to both [counter.ts](src/domains/counter.ts) and [activity.ts](src/domains/activity.ts).
- [upgrades.ts](src/upgrades.ts) contains the ordered list of static upgrade effects.

### Build controls after discovery

The [VideoHub module](https://github.com/bitfocus/companion-module-bmd-videohub/blob/master/src/main.ts) illustrates a common sequence. It starts with saved or provisional counts, revises the layout when the device reports its ports, and refreshes choices after labels or availability change. [Route and lock updates](https://github.com/bitfocus/companion-module-bmd-videohub/blob/master/src/internalAPI.ts) update values and feedback without rebuilding the controls.

[ATEM chooses a model](https://github.com/bitfocus/companion-module-bmd-atem/blob/main/src/main.ts#L201-L225) from a manual override, live switcher state or a cached detection. It [saves the detected model in automatic mode](https://github.com/bitfocus/companion-module-bmd-atem/blob/main/src/main.ts#L630-L659) and [shows it in the form](https://github.com/bitfocus/companion-module-bmd-atem/blob/main/src/config.ts#L53-L68). This starter uses a manual count and remembers the latest inventory, including labels, so the same buttons are available at startup.

The example uses a small WebSocket protocol to demonstrate that lifecycle. To discover two sources, send this single message.

```json
{
	"model": "Router Mini",
	"sources": [
		{ "id": 2, "label": "Camera" },
		{ "id": 7, "label": "Replay" }
	]
}
```

**Select source**, its feedback, per-source variables and presets appear. Select Replay, then resend the snapshot with the same IDs and a new label for source 7. The selection follows the ID. Send `{"sources":[]}` to remove those controls while keeping the other domains.

Start with a stream of full snapshots. For example, a domain that needs no long-lived state can be as small as this factory.

```ts
const sources = Feed.use((feed) =>
	Domain.dynamic(feed.sources, (choices) => (choices.length ? controls(choices) : undefined)),
)
```

`Domain.dynamic` is an Effect that fits directly in `Domain.mount`. For each distinct snapshot, return one domain effect, an array of them, or `undefined` to withdraw the controls. The stream can also come from `SubscriptionRef.changes` on a device service. Put persistent state and subscriptions outside the builder so they survive renames. Keep frequent updates such as tally and signal levels on a separate stream.

Each dynamic domain builds its snapshots in stream order. Independent domains can build concurrently. `Domain.mount` serializes publication, merging each completed snapshot with the latest active controls. It checks duplicate IDs and skips identical inventories. Each replacement closes the previous scope, registers the new definitions and starts their reactions. Returning an empty inventory retires those controls. Other domains keep running.

### Let discovery update configuration

`Field.stored(Discovery)` adds an optional, schema-checked key for non-secret metadata. It has no editor. The example stores one inventory together with the URL that reported it. An automatic connection uses that inventory until the next snapshot for the same URL. A manual count of N fixes IDs 1 through N, using matching labels when available. Switching back to automatic restores the reported IDs. A changed URL cannot inherit the old device's labels.

- Read `yield* settings.get` for an Option, or use `settings.changes` for the current valid config and subsequent distinct versions.
- Call `settings.update(current => ({ ...current, detected }))` when the device reports a change. The adapter serializes updates, validates before saving, skips equal writes and sends changed secrets to their separate store. Preserve user choices and check the endpoint for late replies, as in [the feed](src/feed.ts).

Generate the schema in a single synchronous Effect. Companion can request fields before startup, so do network I/O in the connection and keep discovery results in settings. The adapter runs the same generator to render the editor, decode host settings and validate module saves. Reopen the editor to see a new detection.

```ts
export const BaseConfig = Effect.gen(function* () {
	const ports = Field.stored(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 64 })))
	const current = yield* Module.currentConfig({ ports })
	const max = Option.isSome(current) ? (current.value.ports ?? 64) : 64
	return Schema.Struct({
		ports,
		input: Field.integer({ label: 'Input', min: 1, max, default: 1 }),
	})
})

export type BaseConfig = Effect.Success<typeof BaseConfig>['Type']
```

`Module.currentConfig(fields)` reads the latest decoded settings for this instance during generation. It returns `Option.none()` until the first valid configuration or if those fields fail their schema checks. A rejected edit preserves the last valid limits for the next attempt and suspends device writes until the edit is corrected. Use stable keys for the fields needed to generate the next schema. For fixed settings, `Effect.succeed(Schema.Struct({ ... }))` is enough.

Module saves update the settings stream directly. Companion does not call `configUpdated` for them. Use the stream to drive changes after discovery and the lifecycle hooks to handle host configuration. Saving an inventory leaves the existing socket and subscribers running.

### Define a domain

Use `Domain.define` to keep a domain's schemas, button layouts and behavior together. The adapter infers handler inputs from the option schemas. The `handlers` function receives the module API and a typed variable publisher. Acquire services and allocate state here once per installation. Names and IDs must be unique across domains within each category.

```ts
const level = Domain.define({
	name: 'Level',
	variables: Schema.Struct({ level: Schema.Int.annotate({ title: 'Current level' }) }),
	actions: {
		setLevel: {
			name: 'Set level',
			options: Schema.Struct({
				value: Field.integer({ label: 'Level', min: 0, max: 100, default: 50 }),
			}),
		},
	},
	feedbacks: {},
	handlers: ({ publish }) =>
		Effect.succeed({
			reactions: [publish({ level: 0 })],
			actions: { setLevel: ({ value }) => publish({ level: value }) },
			feedbacks: {},
		}),
})
```

See [the counter](src/domains/counter.ts) for an example that also defines presets, checks a feedback and uses `Effect.fn` to acquire the shared feed.

A reaction is an Effect. Use a finite effect to publish initial values, `Stream.take(1)` to wait for the first valid settings, or `Stream.runForEach` to follow a stream. The runtime starts each reaction in its own scoped fiber after registration. It logs a failed reaction with its domain and index and leaves the other reactions running. Handle recoverable failures inside the stream when the subscription should continue.

Each stream processes its own events in order. Use a semaphore for concurrent reactions and button presses that modify the same state. `ModuleBase` automatically refreshes preset references when Companion renames the connection. User edits and device saves both flow through `settings.changes`.

A new action needs an entry in the contract and its corresponding handler in the same file. The adapter decodes incoming options and encodes outgoing variable values, including transformed types such as big integers. Invalid options produce a warning before the handler runs. For extra JSON messages, use `api.json.parse(MySchema)` and `api.json.stringify(MySchema)` after `const api = yield* ModuleApi`.

### Publish variable changes

Use the domain publisher for a typed snapshot or call `api.setVariableValues` directly for a partial update. Both paths go through the same per-instance change detection. After the initial publication, sending `{ count: 2, target: 10 }` when only the count changed sends `{ count: 2 }` to Companion. Omitted keys keep their values. Passing `undefined` explicitly clears a value. Arrays and objects are compared by content.

Companion replaces the entire variable definition map. `ModuleApi` sends it once and again when an ID or definition changes. Removing an ID forgets its previous value, so reintroducing it publishes its initial value again. `Domain.mount` combines the definitions of all active domains automatically. Modules using `ModuleApi` directly should assemble their complete map before calling `api.setVariableDefinitions`.

### Define fields

Each [Field helper](src/module-api/fields.ts) returns an Effect schema. The struct key becomes the field ID. Pass editor options such as `label`, `description`, and `width` to the helper. Apply extra schema checks where needed.

| Helper              | Decoded value                                                | Available in |
| ------------------- | ------------------------------------------------------------ | ------------ |
| `staticText`        | Display only                                                 | All forms    |
| `text`              | String                                                       | All forms    |
| `number`, `integer` | Bounded number                                               | All forms    |
| `checkbox`          | Boolean                                                      | All forms    |
| `color`             | Numeric color or CSS string according to `returnType`        | All forms    |
| `dropdown`          | Choice ID, plus strings if custom entries are enabled        | All forms    |
| `multiDropdown`     | Array of unique choice IDs                                   | All forms    |
| `secret`            | `Redacted<string>`                                           | Config       |
| `bonjourDevice`     | `Option<string>` with manual selection represented by `None` | Config       |
| `customVariable`    | Variable name, deprecated by Companion                       | Actions      |

`Field.optionalWebSocket` specializes text input, mapping an empty address to `Option.none()`. For a Bonjour field, also declare its discovery query in the manifest. Use `Field.stored` for non-secret metadata. Use `settings.update` for discovery and other changes that local consumers should observe. For direct host writes with an explicit schema, `yield* api.saveConfig(schema)(value)` encodes settings and separates secrets. Avoid putting credentials in URLs or defaults.

### Share a connection

`Effect.provideServiceEffect` acquires one `Feed` in the module scope. All three domains access that service with `yield* Feed`, including domains mounted on later connections. The source inventory comes from settings. Each subscriber to `feed.increments` receives every increment through a bounded Effect PubSub. Its 256-event buffer applies backpressure when a subscriber falls behind. Each message is decoded once. The counter stays subscribed across reconnects. Remote activity subscribes once per session. Each increment publishes two variable updates, one per counting domain. For high-rate meters, consider sampling the latest display value. Keep every event when accumulating counts. Local presses affect only the counter. To support a different device, replace the feed with a service exposing your device operations and event schemas.

### Choose which domains reset on reconnect

Use `Domain.mount` for both static and dynamic domains. The surrounding Effect scope determines how long the controls live. Mount persistent controls in `make` and session controls in `whileConnected`. Each call adds to the same instance's controls.

If all controls depend on a live device, mount them only in `whileConnected`.

```ts
const setup = Connection.make({
	whileConnected: Domain.mount([routing, tally]),
})
```

The [supervisor](src/module-api/connection.ts) opens a session, runs `whileConnected`, reports success and starts listening. Install subscriptions here. Use a reaction for work that needs incoming packets so setup can finish. A setup failure can return a typed `ConnectionError` and follows the same retry rules as opening the connection.

When a session ends, its scope interrupts reactions and pending domain actions, releases resources and withdraws the group's controls before the next attempt. Removed variables are cleared. A fresh connection runs the domain effects again, including state allocation inside `handlers`. For a smaller reset, register an `Effect.addFinalizer` in `whileConnected` that clears a shared device cache. Keep stable metadata in settings.

A new session key interrupts the previous listener or retry delay. Keep the same key for unrelated changes such as a new counter target. Invalid settings stop the session. The example keeps the counter total and the last inventory for that URL, while the activity history starts at zero on every new connection.

The WebSocket handshake has an eight-second timeout. The supervisor allows ten seconds for a custom open operation. Transient failures retry with exponential backoff starting at 500 ms and capped at 24 s before ±20% jitter. A connection that lasted at least 30 seconds gets an immediate reconnect and a fresh schedule. Recognized authentication and configuration failures stop retries until settings are reapplied. Some WebSocket implementations hide HTTP handshake status, so unclassified failures retry. The example has no replay or deduplication protocol.

### Report module status

[ModuleStatus](src/module-api/module-status.ts) combines reports from independent sources into Companion's single instance status. Each supervisor and the config validator have their own source. Give application concerns stable names so they can be updated or cleared independently.

```ts
const reportDiscovery = Effect.fn('Discovery.report')(function* (ready: boolean) {
	const status = yield* ModuleStatus
	if (ready) {
		yield* status.clear('discovery')
	} else {
		yield* status.set('discovery', Status.UnknownWarning, 'Waiting for device capabilities')
	}
})
```

A connection failure takes precedence over a discovery warning. If the warning is still active when the connection recovers, Companion shows it again. Priority from highest to lowest is `BadConfig`, `AuthenticationFailure`, `InsufficientPermissions`, `UnknownError`, `ConnectionFailure`, `Disconnected`, `Connecting`, `UnknownWarning`, then `Ok`. The most recently changed report wins a tie. Clearing the last report restores `Ok`.

Read `yield* status.get` for an `Option<StatusReport>`. It is empty before the first report. `status.changes` emits the current report when available and subsequent changes. Only changes to the visible status or message reach Companion. The SDK command `api.updateStatus` writes to the source named `module`. A failed reaction is logged and leaves status reporting to the module.

### Log and test

Use `Effect.logDebug`, `Effect.logInfo`, `Effect.logWarning` and `Effect.logError`. Add context with `Effect.annotateLogs` and timings with `Effect.withLogSpan`. The logger forwards messages, annotations, spans and causes to the right Companion instance. Trace uses debug and fatal uses error. Keep secrets redacted.

[ModuleApi](src/module-api/module-api.ts) exposes the host commands as effects. [ModuleBase](src/module-api/module-base.ts) runs the instance program and serializes configuration changes. [The SDK entry point](src/module-api/entrypoint.ts) owns Companion's exports. Runtime execution, abort signals, SDK callbacks and JSON conversion stay in the adapter.

### SDK coverage

The [SDK tests](test/sdk.test.ts) track public value exports from `@companion-module/base` 2.1.3. The [service tests](test/module-api.test.ts) also check the instance methods. Host-side IPC is Companion's responsibility.

| Capability                                         | Effect interface                                                                                                                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Startup, changes and teardown                      | Return `init(config, first)`, `configUpdated`, shared `configure`, `invalidConfig` or `destroy` from `make`. Resource finalizers run on disposal. Invalid startup settings defer `init` until the first valid configuration.                                                                                                                                                                                       |
| HTTP and recording                                 | Return `http` or `recording` from `make`. Capture any shared services in their closures.                                                                                                                                                                                                                                                                                                                           |
| Instance options and settings                      | Pass the `config` Effect and optional `options` to `Module.define`. Read `api.id`, `api.label`, `api.instanceOptions` and use `api.setInstanceOptions`. Pass `'config'` or `'secrets'` as the second argument to the schema-bound saver to update one store.                                                                                                                                                       |
| Result actions, learn, subscriptions and feedbacks | Use `definitions` inside the contract's handlers for full Effect callbacks, including value and advanced feedbacks. Use `actionFields` and `feedbackFields` to render option schemas. These callbacks receive the full SDK event, so decode options with `api.json.decode`. Normal contract handlers receive decoded options and event metadata. Use `yield* ActionContext` for the legacy custom-variable setter. |
| Presets and graphics                               | Supply `definitions.presets` for custom sections and template or layered presets. Supply `definitions.compositeElements` for graphics. The service also exposes all five definition setters.                                                                                                                                                                                                                       |
| Variables, feedback checks and subscriptions       | Use `api.setVariableValues`, `api.getVariableValue` (an Option), `api.checkAllFeedbacks`, `api.checkFeedbacks`, `api.checkFeedbacksById`, `api.subscribeActions`, `api.unsubscribeActions` and `api.unsubscribeFeedbacks`.                                                                                                                                                                                         |
| Recording, OSC and status                          | Use `api.recordAction`, `api.oscSend`, `ModuleStatus`, `api.updateStatus` and native Effect log functions. Use Duration for recorded delays and learn timeouts.                                                                                                                                                                                                                                                    |
| Networking                                         | `Network.tcp`, `Network.telnet` and `Network.udp` return scoped clients with an event stream and effectful sends. `api.createSharedUdpSocket` joins Companion's shared socket and exposes a message stream. Scope closure releases each client. Disable SDK reconnect when wrapping a TCP or Telnet client in your own retry supervisor.                                                                           |
| Utilities                                          | `Color`, `Escape`, `Regex`, graphics enums and the preset API version are available through the public API. Use Effect's `Function.identity` and `Match.exhaustive` for the literal and exhaustiveness helpers.                                                                                                                                                                                                    |

Use a substitute layer to [test a domain](test/counter.test.ts). The [connection tests](test/connection.test.ts) use Effect's test clock and a fake transport to exercise both subscribers without a server.

### Upgrade saved modules

Append each synchronous `Upgrade` effect to the list. Companion tracks published scripts by index. Keep their order and return only changed items. Read inputs via `yield* UpgradeInput`. These scripts run before a connection exists. Use `Upgrade.empty`, `Upgrade.booleanFeedback`, `Upgrade.builtinInvert`, `Upgrade.actionResultStore`, `Upgrade.numericExpression` and `Upgrade.booleanExpression` for the SDK migrations. The example adds a missing literal amount and preserves user expressions.

## Development checks

- `yarn check` runs TypeScript, strict Effect-aware Oxlint, Oxfmt verification and the tests. Warnings fail the lint step.
- `yarn format` formats the tree. `yarn lint:fix` applies available lint fixes.
- `yarn check:effect` reports additional diagnostics. Effect 4 marks its socket API unstable. The lint exception is confined to the socket adapter, runtime wiring and transport tests.
- `yarn package` builds the distributable archive. `yarn companion-module-check` runs the SDK checks.

Before publishing, update the package name, manifest ID, repository URLs, maintainers, manufacturer, products, help and tests. Run `yarn install` after renaming to update the lockfile. Keep the package and manifest entry points aligned.

Adapted from the [Bitfocus TypeScript template](https://github.com/bitfocus/companion-module-template-ts/tree/25cc99d9a7a1698a1d80a73ea68670a9d7c2d0ad) under the [MIT license](LICENSE).
