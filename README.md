# Companion Effect module template

> [!WARNING]
>
> ## 🚧 Work In Progress
>
> **This template is not ready for production modules.** The API is still changing. Modules you have already created do not get later changes or fixes, so you would have to port them by hand.
>
> The shared code in `src/module-api` should become a package, so modules can receive fixes. Until then, every module has its own copy.

Build a Bitfocus Companion module with TypeScript and Effect 4. Each domain keeps its actions, feedbacks, variables and presets in one file. The included **Effect Counter** runs offline and can connect to a WebSocket server for live updates and source discovery.

## Run the example

Use Node.js 26.13 or a newer 26.x release and a Companion build with the Node 26 runtime. Corepack selects the Yarn version pinned in [package.json](package.json). If Corepack is missing, run `npm install --global corepack` and `corepack enable`.

1. Click **Use this template** on GitHub and clone your repository into a subfolder of your [Companion development folder](https://companion.free/for-developers/module-development/home/).
2. Point the Companion launcher at the parent folder.
3. In the cloned repository, run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter** in Companion. Leave the URL blank, set **Target count** to 3 and drag **Count up** onto a button. Press it three times to turn it green.

Set **Manual source count** to 4 to try the source selector offline. The [module help](companion/HELP.md) includes WebSocket messages for testing live updates and discovery.

## How a button works

Open [the counter domain](src/domains/counter.ts) and follow **Count up** from its preset to its action.

| Part             | What the example does                                                                                                                |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| Preset           | **Count up** binds `press` to `add` with an amount of 1 and `when` to `atTarget`.                                                    |
| Action           | **Add to count** validates the amount, updates the count and publishes the new state.                                                |
| Variables        | `state.text('count')` and `state.text('target')` put live values in the button text, using the connection label.                     |
| Boolean feedback | **Count has reached the target** turns the button green at or above the target.                                                      |
| Value feedback   | **Amount left to reach the target** returns a number. With a target of 3, pressing the button takes it from 3 to 2, 1 and finally 0. |

`feedback` changes the look of a button while its `when` is true. `value` returns a result that matches a schema such as `Schema.Int`. Only a `feedback` can drive a preset’s `when`. The [sources domain](src/domains/sources.ts) shows how to generate one preset per device input and keep its text current after a rename.

## Choose when controls are available

Companion runs `make` in [src/main.ts](src/main.ts) once per module instance.

```ts
export const make = Effect.all(
	[
		// Always available, so buttons can be edited while the device is offline.
		Domain.mount([counter, sources, discovery]),
		Connection.webSocket({
			client: Device,
			connectTo: ConfigValues.select(({ url }) => url),
			// Belongs to one connection. Starts again on each reconnect.
			whileConnected: Effect.andThen(saveInventory, Domain.mount([activity])),
		}),
	],
	{ discard: true },
).pipe(Device.provide)

export default Module.define({ config: ConfigValues, upgrades, make })
```

**Mount controls directly by default.** They stay registered while the device is offline, so people can still set up and edit their buttons. A command sent offline logs that the device is disconnected.

Use `whileConnected` for work and values that belong to one connection. It runs again on each reconnect, and everything it started stops on disconnect. No messages are delivered until it returns, so start anything that keeps running with `Effect.forkScoped`, or put it in a domain’s `reactions`. Controls mounted there disappear with the connection, so use it for controls only when they mean nothing without one.

| Part                                       | What happens on reconnect                                                                         |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| [Counter](src/domains/counter.ts)          | Keeps its total. Local buttons work during an outage.                                             |
| [Sources](src/domains/sources.ts)          | Keeps the last inventory for the configured URL. Renaming a source preserves its selection by ID. |
| [Source discovery](src/domains/sources.ts) | **Request sources** is always available.                                                          |
| [Save inventory](src/domains/sources.ts)   | Starts again, tied to the new connection’s address.                                               |
| [Activity](src/domains/activity.ts)        | Clears its values and removes its controls on disconnect. Starts at zero on each new connection.  |

## Build your module

### Define settings

[BaseConfig](src/config.ts) is a synchronous Effect that builds the form schema. Use [Field](src/module-api/fields.ts) to define each editor and its decoded type together. Read previous values with `Module.currentConfig` when the form depends on device discovery.

Derive the live service once with `export const ConfigValues = Module.configValues(BaseConfig)`. Register it as `config: ConfigValues` in `Module.define`. Each module instance gets its own settings.

```ts
Domain.define({ target: ConfigValues.select(({ target }) => target) }, ({ target }) => ({ … }))
```

- Select only the values you need. A selection is read-only.
- `target.get` reads the current value. It is `Option.none()` until the settings are valid.
- Subscribe to `target.changes` for the current value and later changes to it. Edits to other settings are skipped.
- To save discovery data, use the whole `ConfigValues` service with `settings.update`, and `Field.stored` for the field. Use `Field.secret` for credentials.

### Connect to a device

Companion’s SDK handles IPC with the host. Everything below is about the external device.

1. Describe the messages in [src/device.ts](src/device.ts). `Rpc.Service` turns an incoming and an outgoing schema into a service.
2. Add `Device.provide` to `make`, so the device lives as long as the module.
3. Open the connection with `Connection.webSocket` or `Connection.tcp`. Select everything it depends on in `connectTo`, including credentials. A change to any of it reconnects, including one the module saves itself. `Option.none()` means offline.
4. List `device: Device` in the first argument of a domain. Its function then receives `device`.

```ts
device.receive(Increment) // a Stream of one kind of message
device.send({ command: 'requestSources' }) // an Effect
device.request({ command: 'status', id }, { reply: Status, matching: (reply) => reply.id === id })
```

- Subscriptions survive reconnects. Invalid messages are skipped. The first 20 different reasons are logged once per connection, and the rest at debug level.
- Commands are sent in order. Offline commands fail with `ConnectionError`. Pending commands are never replayed on a new connection.
- A request fails after 5 seconds without a reply. Change that with `timeout`. Without `matching`, requests run one at a time and take the first reply of that kind. After a timeout or a cancelled request, the next one waits up to the same time again for the late reply, so the two are not mixed up. Prefer an ID when the device supports it.
- Handle messages quickly, because a slow subscriber slows the device down for everybody. One that is stuck for a second logs a warning and loses its oldest messages, so the others can continue.
- Work inside `whileConnected` can use `CurrentConnection` to see which address it belongs to. Using it anywhere else is a type error.

#### Log in

Put a login in `handshake`. Until it succeeds, the device is offline to every domain. Messages that arrive meanwhile are delivered once `whileConnected` has run.

```ts
Connection.webSocket({
	client: Device,
	connectTo: ConfigValues.select(({ url, password }) => Option.map(url, (url) => ({ url, password }))),
	handshake: (session, { password }) =>
		session.request({ password: Redacted.value(password) }, { reply: LoginResult }).pipe(
			Effect.filterOrFail(
				({ ok }) => ok,
				() => new ConnectionError({ kind: 'authentication', message: 'Wrong password' }),
			),
		),
})
```

Use `session.next(schema)` to wait for something the device sends first. The login may take 10 seconds. Set `handshakeTimeout` when somebody has to confirm on the device. For a login in the HTTP request, add `headers` to the `connectTo` value.

If the login itself saves a new token, read the token with `settings.get` inside `handshake` instead of selecting it. Selecting it would reconnect after every login.

#### Use TCP or plain text

`Connection.tcp` connects to `{ host, port }` and splits messages at a line feed. Set `delimiter` for anything else. Add `format: 'text'` when messages are not JSON. Each schema then decodes from and encodes to a string.

```ts
export class Amplifier extends Rpc.Service<Amplifier>()('example/Amplifier', {
	format: 'text',
	incoming: Volume,
	outgoing: Schema.String,
	heartbeat: { every: Duration.seconds(10), command: 'PING' },
}) {}
```

For another transport, implement `Transport` and pass `device.session(transport)` to `Connection.mount`.

#### Lost connections

- Transient failures are retried with exponential backoff and jitter by the [supervisor](src/module-api/connection.ts).
- A failed login, or an address that cannot be valid, waits until the settings are saved again. An address nobody answers is retried.
- HTTP status 401 and 403 and close codes 1008, 4401 and 4403 count as a failed login. HTTP status 400, 404 and 426 and close codes 1002 and 1003 count as wrong settings.
- WebSockets are pinged every 15 seconds, so a device that vanished is noticed. For TCP, add a `heartbeat` command that the device answers.
- For a `wss://` device with its own certificate, set `allowSelfSigned: true` in the `connectTo` value. This accepts any certificate, so offer it as a setting.

Native Effect logs go to Companion.

### Report a status

Create a [ModuleStatus](src/module-api/module-status.ts) in a domain or service, then set and clear it as the condition changes.

```ts
export const signal = Domain.define({ lowSignal: ModuleStatus.create(Status.UnknownWarning) }, ({ lowSignal }) => ({
	name: 'Signal',
	actions: {
		warn: action({ name: 'Report low signal', run: () => lowSignal.set('Input 3 has no signal') }),
		dismiss: action({ name: 'Dismiss warning', run: () => lowSignal.clear }),
	},
}))
```

- It clears itself when the scope that created it closes. In a `whileConnected` domain, that is on disconnect.
- Each one is independent. Companion shows the most severe status that is currently set.
- For something that moves between statuses, use `ModuleStatus.track` and call `set(status, message)`.

### Add a domain

A domain is an Effect that returns its controls. The first argument lists the services and state it uses. The second is a function that receives them by name.

```ts
const State = Schema.Struct({ level: Schema.Int.annotate({ title: 'Light level' }) })

export const lamp = Domain.define({ state: variables(State), device: Device }, ({ state, device, refresh }) => ({
	name: 'Lamp',
	variables: state,
	actions: {
		off: action({
			name: 'Turn off',
			run: () => Effect.all([state.publish({ level: 0 }), refresh('lit')], { discard: true }),
		}),
		sources: action({ name: 'Request sources', run: () => device.send({ command: 'requestSources' }) }),
	},
	feedbacks: {
		lit: feedback({
			name: 'Lamp is on',
			style: { bgcolor: 0xffcc00 },
			when: () =>
				Effect.map(
					state.get,
					Option.exists(({ level }) => level > 0),
				),
		}),
	},
	presets: {
		off: { name: 'Turn off', text: `Off\n${state.text('level')}`, press: { id: 'off' }, when: { id: 'lit' } },
	},
}))
```

- An `action` has a `run`, a `feedback` a `when`, and a `value` a `read`. Add `options` to any of them, and its input is inferred from that schema.
- `variables` creates typed variables that remember their latest values, so they can also hold the state.
- Use `refresh` for the feedbacks that a change affects. They are checked after the variables have been sent.
- Use `reactions` to publish initial values or follow a stream. They start after registration and stop when the scope closes.
- Use `Domain.dynamic` when discovery changes the available controls. An action that is already running finishes, even if its controls are rebuilt meanwhile. It can no longer publish variables then, so keep what it changes, and other long-lived state, outside the builder and handle frequent value updates in reactions.

[The counter](src/domains/counter.ts) is a larger example. Import the [public API](src/module-api/index.ts) in module code. The adapter handles SDK callbacks, cancellation and JSON conversion. To answer HTTP requests or record actions, return `{ http, recording }` from `make`.

### Update variables

```ts
state.publish({ level: 5, muted: false }) // sets every value
state.update({ level: 5 }) // sets some of them
state.update(({ level = 0 }) => ({ level: level + 1 })) // from the current value, with nothing in between
state.read('level') // one value
state.get // all values, once each has been set
```

Reading always gives the latest value. Companion only receives values that changed, collected into batches:

- The first change goes out at once, and later ones at most every 50 ms.
- An action sends its changes before it finishes, so the next action on the same button sees them.

Choose another strategy per domain, or for the whole module with `send` in `Module.define`:

```ts
variables(Meters, { send: Send.every(Duration.millis(200)) })
variables(Fader, { send: Send.whenQuiet(Duration.millis(200)) }) // after a pause, or after 1 second at most
variables(Steps, { send: Send.immediately }) // every change, for triggers that must not miss one
```

A strategy is a function from the stream of changes to the stream of moments to send, so you can write your own with any `Stream` operator. This one sends mute at once and the rest at most every 100 ms:

```ts
const urgentMute = (changes: Stream.Stream<Partial<typeof State.Type>>) =>
	Stream.merge(
		changes.pipe(Stream.filter((change) => 'muted' in change)),
		changes.pipe(Send.every(Duration.millis(100))),
	)
```

It only decides when to send. Everything that changed since the last time is included, so skipping an element loses nothing. Values wait for the next element though, so a strategy must always let one through after the last change.

In a domain with thousands of variables, prefer `update` and `read`. Their cost does not depend on how many there are. Adding, removing or renaming variables sends the whole list to Companion again, so keep the set stable.

### Test a domain

A domain returns typed values, so a test can call its controls without Companion. Provide substitutes for the services it uses.

```ts
const program = Effect.gen(function* () {
	const { actions, feedbacks, variables } = yield* lamp
	yield* actions.off.run({})
	assert.deepEqual(yield* variables.get, Option.some({ level: 0 }))
	assert.equal(yield* feedbacks.lit.when({}), false)
})
await Effect.runPromise(program.pipe(Effect.scoped, Effect.provideService(Device, testDevice())))
```

See [the counter test](test/counter.test.ts) for a complete example with `testDevice` and `testSettings`.

## Check and package

| Command                       | Purpose                                                           |
| ----------------------------- | ----------------------------------------------------------------- |
| `yarn check`                  | Type-check, lint with Oxlint, verify formatting and run tests     |
| `yarn check:effect`           | Review Effect diagnostics, including unstable socket API warnings |
| `yarn package`                | Build the distributable archive                                   |
| `yarn companion-module-check` | Validate the module with Companion's tooling                      |

Before publishing, update [package.json](package.json), the [manifest](companion/manifest.json), [help](companion/HELP.md) and [tests](test). Run `yarn install` after renaming the package. Append synchronous migrations to [src/upgrades.ts](src/upgrades.ts) in release order. Companion tracks them by index.

Adapted from the [Bitfocus TypeScript template](https://github.com/bitfocus/companion-module-template-ts/tree/25cc99d9a7a1698a1d80a73ea68670a9d7c2d0ad) under the [MIT license](LICENSE).
