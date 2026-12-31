# Companion Effect module template

Build a Bitfocus Companion module with TypeScript and Effect 4. Each domain keeps its actions, feedbacks, variables and presets in one file. The included **Effect Counter** runs offline and can connect to a WebSocket server for live updates and source discovery.

## Run the example

Use Node.js 26.13 or a newer 26.x release and a Companion build with the Node 26 runtime. Corepack selects the Yarn version pinned in [package.json](package.json). If Corepack is missing, run `npm install --global corepack` and `corepack enable`.

1. Click **Use this template** on GitHub and clone your repository into a subfolder of your [Companion development folder](https://companion.free/for-developers/module-development/home/).
2. Point the Companion launcher at the parent folder.
3. In the cloned repository, run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter** in Companion. Leave the URL blank, set **Target count** to 3 and drag **Count up** onto a button. Press it three times to turn it green.

Set **Manual source count** to 4 to try the source selector offline. The [module help](companion/HELP.md) includes WebSocket messages for testing live updates and discovery.

## Choose when controls are available

Companion runs `make` in [src/main.ts](src/main.ts) once per module instance. Call `Domain.mount` in `make` for controls that should work offline. Call it in `whileConnected` for controls that should start fresh with each session.

```ts
export const make = Effect.fn('Example.make')(
	function* (settings: Settings<BaseConfig>) {
		const device = yield* Device
		yield* Domain.mount([sources, counter(settings)])
		const connection = yield* Connection.make({
			whileConnected: Domain.mount([discovery, activity]),
		})
		return {
			configure: (config: BaseConfig) => connection.replace(device.session(config)),
			invalidConfig: connection.stop,
		}
	},
	(setup, settings) => Effect.provideServiceEffect(setup, Device, Device.make(settings)),
)

export default Module.define({ config: BaseConfig, upgrades, make })
```

| Domain                                     | What happens on reconnect                                                                         |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| [Counter](src/domains/counter.ts)          | Keeps its total. Local buttons work during an outage.                                             |
| [Sources](src/domains/sources.ts)          | Keeps the last inventory for the configured URL. Renaming a source preserves its selection by ID. |
| [Source discovery](src/domains/sources.ts) | **Request sources** is available as soon as the socket opens, even before the first inventory.    |
| [Activity](src/domains/activity.ts)        | Clears its values and removes its controls on disconnect. Starts at zero on each new connection.  |

If every control needs a live device, mount all domains in `whileConnected`. This Effect must finish before the supervisor starts listening. Use a domain reaction to wait for incoming messages.

## Build your module

### Define settings

[BaseConfig](src/config.ts) is a synchronous Effect that returns the configuration schema. Use [Field](src/module-api/fields.ts) to define each input’s editor and decoded type together. The example composes `Field.text` with `Schema.decodeTo` to turn a blank WebSocket URL into `Option.none()`.

- Read previous values with `Module.currentConfig` when generating the form.
- Use `settings.changes` to react to user edits and device reports.
- Save stable discovery data with `settings.update` and `Field.stored`. Use `Field.secret` for credentials.

### Connect to a device

Each Companion instance gets one [Device](src/device.ts) service. A domain uses `const device = yield* Device` to subscribe to `device.increments` or `device.sources`, or to run a command with `yield* device.requestSources`. Persistent subscriptions survive reconnects.

Define incoming and outgoing schemas in the device service. `webSocketClient` handles JSON conversion and sends commands in order on the current socket. A call made offline fails with `ConnectionError`. Pending commands are never replayed on a new connection. Keep the session key stable across unrelated config edits so `connection.replace` can reuse the connection.

The [supervisor](src/module-api/connection.ts) retries transient failures with exponential backoff and jitter. Authentication and configuration failures wait for settings to be reapplied. Use [ModuleStatus](src/module-api/module-status.ts) to set and clear named warnings independently. Native Effect logs go to Companion.

### Add a domain

Start with [the counter](src/domains/counter.ts). Use `Domain.define` for the schemas and implement the behavior in `handlers`. Action and feedback inputs are inferred from their option schemas.

- Use `reactions` to publish initial values or follow a stream. Reactions start after registration and stop when the scope closes.
- Use `publish` for a typed variable snapshot and `api.checkFeedbacks` for affected feedbacks. Only changed variable definitions and values reach Companion.
- Use `Domain.dynamic` when discovery changes the available controls. Keep long-lived state outside the builder and handle frequent value updates in reactions.

Import the [public API](src/module-api/index.ts) in module code. The adapter handles SDK callbacks, cancellation and JSON conversion.

## Check and package

| Command                       | Purpose                                                           |
| ----------------------------- | ----------------------------------------------------------------- |
| `yarn check`                  | Type-check, lint with Oxlint, verify formatting and run tests     |
| `yarn check:effect`           | Review Effect diagnostics, including unstable socket API warnings |
| `yarn package`                | Build the distributable archive                                   |
| `yarn companion-module-check` | Validate the module with Companion's tooling                      |

Before publishing, update [package.json](package.json), the [manifest](companion/manifest.json), [help](companion/HELP.md) and [tests](test). Run `yarn install` after renaming the package. Append synchronous migrations to [src/upgrades.ts](src/upgrades.ts) in release order. Companion tracks them by index.

Adapted from the [Bitfocus TypeScript template](https://github.com/bitfocus/companion-module-template-ts/tree/25cc99d9a7a1698a1d80a73ea68670a9d7c2d0ad) under the [MIT license](LICENSE).
