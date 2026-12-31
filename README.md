# Companion Effect module template

Build a Bitfocus Companion module with TypeScript and Effect 4. Each domain keeps its actions, feedbacks, variables and presets in one file. The included **Effect Counter** runs offline and can connect to a WebSocket server for live updates and source discovery.

## Run the example

Use Node.js 26.13 or a newer 26.x release and a Companion build with the Node 26 runtime. Corepack selects the Yarn version pinned in [package.json](package.json). If Corepack is missing, run `npm install --global corepack` and `corepack enable`.

1. Click **Use this template** on GitHub and clone your repository into a subfolder of your [Companion development folder](https://companion.free/for-developers/module-development/home/).
2. Point the Companion launcher at the parent folder.
3. In the cloned repository, run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter** in Companion. Leave the URL blank, set **Target count** to 3 and drag **Count up** onto a button. Press it three times to turn it green.

Set **Manual source count** to 4 to try the source selector offline. The [module help](companion/HELP.md) includes WebSocket messages for testing live updates and discovery.

## How a button works

Open [the counter domain](src/domains/counter.ts) and follow **Count up** from its preset to its handlers.

| Part             | What the example does                                                                                                                |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| Preset           | **Count up** binds `press` to `add` with an amount of 1 and `when` to `atTarget`.                                                    |
| Action           | **Add to count** validates the amount, updates the count and publishes the new state.                                                |
| Variables        | `variable('count')` and `variable('target')` put live values in the button text, using the connection label.                         |
| Boolean feedback | **Count has reached the target** turns the button green at or above the target.                                                      |
| Value feedback   | **Amount left to reach the target** returns a number. With a target of 3, pressing the button takes it from 3 to 2, 1 and finally 0. |

Use `style` for a boolean feedback and `value` for a result schema such as `Schema.Int`. Only boolean feedbacks can drive a preset’s `when`. The [sources domain](src/domains/sources.ts) shows how to generate one preset per device input and keep its text current after a rename.

## Choose when controls are available

Companion runs `make` in [src/main.ts](src/main.ts) once per module instance. Mount persistent domains directly. Then open the connection and list the controls that need a live device in `whileConnected`. Each connection gets a fresh set of those controls.

```ts
export const make = Effect.gen(function* () {
	const settings = yield* ConfigValues
	const device = yield* Device

	yield* Domain.mount([sources, counter])

	yield* Connection.webSocket({
		client: device,
		url: settings.select(({ url }) => url),
		whileConnected: Domain.mount([discovery, activity]),
	})
}).pipe(Effect.provideServiceEffect(Device, Device.make))

export default Module.define({ config: ConfigValues, upgrades, make })
```

| Domain                                     | What happens on reconnect                                                                         |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| [Counter](src/domains/counter.ts)          | Keeps its total. Local buttons work during an outage.                                             |
| [Sources](src/domains/sources.ts)          | Keeps the last inventory for the configured URL. Renaming a source preserves its selection by ID. |
| [Source discovery](src/domains/sources.ts) | **Request sources** is available as soon as the socket opens, even before the first inventory.    |
| [Activity](src/domains/activity.ts)        | Clears its values and removes its controls on disconnect. Starts at zero on each new connection.  |

If every control needs a live device, mount all domains in `whileConnected`. Setup runs before the first message is processed, so use a domain reaction for ongoing work.

## Build your module

### Define settings

[BaseConfig](src/config.ts) is a synchronous Effect that builds the form schema. Use [Field](src/module-api/fields.ts) to define each editor and its decoded type together. Read previous values with `Module.currentConfig` when the form depends on device discovery.

Derive the live service once with `export const ConfigValues = Module.configValues(BaseConfig)`. Register it as `config: ConfigValues` in `Module.define`. Each module instance gets its own settings. Read them with `const settings = yield* ConfigValues` in a service or domain.

```ts
const target = settings.select(({ target }) => target)
```

- Select only the values you need. A selection is read-only.
- Read the current value with `yield* target.get`. It returns `Option.none()` until the settings are valid.
- Subscribe to `target.changes` for the current value and later changes to it. Edits to other settings are skipped.
- Save stable discovery data with `settings.update` and `Field.stored`. Use `Field.secret` for credentials.

### Connect to a device

Companion’s SDK handles IPC with the host. Everything below is about the external device.

1. Describe the messages in [src/device.ts](src/device.ts). `Rpc.Service` turns an incoming and an outgoing schema into a service.
2. Open the connection in [src/main.ts](src/main.ts) with `Connection.webSocket`. Pass the device as `client` and select its `url` from the settings. Saving an unchanged URL keeps a healthy socket open. Clearing the URL selects offline mode.
3. Get the device in any domain with `const device = yield* Device`.

```ts
device.receive(Increment) // a Stream of one kind of message
device.send({ command: 'requestSources' }) // an Effect
```

- Subscriptions survive reconnects. Invalid messages are logged and skipped.
- Commands are sent in order. Offline commands fail with `ConnectionError`. Pending commands are never replayed on a new connection.
- A domain inside `whileConnected` can read `yield* CurrentConnection` to see which URL it belongs to. Mounting that domain anywhere else is a type error.
- For another text protocol, implement `Transport` and pass `device.session(transport)` to `Connection.mount`. Select every setting the session depends on, including credentials. A change to any of them reconnects.

The [supervisor](src/module-api/connection.ts) retries transient failures with exponential backoff and jitter. Authentication and configuration failures wait for settings to be reapplied. Native Effect logs go to Companion.

### Report a status

Create a [ModuleStatus](src/module-api/module-status.ts) in a domain or service, then set and clear it as the condition changes.

```ts
handlers: Effect.fn('Inputs.handlers')(function* () {
	const lowSignal = yield* ModuleStatus.create(Status.UnknownWarning)

	yield* lowSignal.set('Input 3 has no signal')
	yield* lowSignal.clear
	// ...
})
```

- It clears itself when the scope that created it closes. In a `whileConnected` domain, that is on disconnect.
- Each one is independent. Companion shows the most severe status that is currently set.
- For something that moves between statuses, use `yield* ModuleStatus.track` and `set(status, message)`.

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
