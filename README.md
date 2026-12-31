# Companion Effect module template

> [!WARNING]
>
> ## 🚧 Work In Progress
>
> **This template is not ready for production modules.** The API is still changing. Modules you have already created do not get later changes or fixes, so you would have to port them by hand.

Build a [Bitfocus Companion](https://bitfocus.io/companion) module with TypeScript and [Effect 4](https://effect.website). You describe what a button can do, and the template handles the connection, reconnects, validation and cleanup.

```ts
export const discovery = Domain.define({ device: Device }, ({ device }) => ({
	name: 'Source discovery',
	actions: {
		requestSources: action({
			name: 'Request sources',
			run: () => device.send({ command: 'requestSources' }),
		}),
	},
	presets: {
		requestSources: { name: 'Request sources', text: 'Request\nsources', press: { id: 'requestSources' } },
	},
}))
```

[Run the example](#run-the-example) · [Find your way around](#find-your-way-around) · [Domains](#domains) · [Variables](#variables) · [Settings](#settings) · [Devices](#devices) · [Statuses and logs](#statuses-and-logs) · [Tests](#tests) · [Publish](#check-and-publish)

## Run the example

You need Node.js 26.13 or a newer 26.x release, and a Companion build with the Node 26 runtime. Corepack selects the right Yarn version. If it is missing, run `npm install --global corepack` and `corepack enable`.

1. Click **Use this template** on GitHub and clone your repository into a subfolder of your [Companion development folder](https://companion.free/for-developers/module-development/home/).
2. Point the Companion launcher at the parent folder.
3. In the cloned repository, run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter** in Companion. Leave the URL blank, set **Target count** to 3 and drag **Count up** onto a button. Press it three times to turn it green.

Set **Manual source count** to 4 to try the source selector offline. The [module help](companion/HELP.md) has WebSocket messages for testing live updates and discovery.

## Find your way around

| File                               | What it holds                                                          |
| ---------------------------------- | ---------------------------------------------------------------------- |
| [src/main.ts](src/main.ts)         | What the module consists of                                            |
| [src/config.ts](src/config.ts)     | The settings form                                                      |
| [src/device.ts](src/device.ts)     | The messages the device sends and understands                          |
| [src/domains](src/domains)         | Actions, feedbacks, variables and presets, one file per topic          |
| [src/upgrades.ts](src/upgrades.ts) | Migrations for buttons people have already saved                       |
| [src/module-api](src/module-api)   | The adapter around the Companion SDK. You should not need to change it |

`main.ts` describes the whole module:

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

## Domains

A domain is an Effect that returns its controls. The first argument lists the services and state it uses. The second is a function that receives them by name.

```ts
const State = Schema.Struct({ level: Schema.Int.annotate({ title: 'Light level' }) })
const Level = Schema.Struct({ level: Field.integer({ label: 'Level', min: 0, max: 100, default: 100 }) })

export const lamp = Domain.define({ state: variables(State) }, ({ state, refresh }) => {
	const set = (level: number) => Effect.andThen(state.update({ level }), refresh('lit'))
	return {
		name: 'Lamp',
		variables: state,
		actions: {
			dim: action({ name: 'Set level', options: Level, run: ({ level }) => set(level) }),
			off: action({ name: 'Turn off', run: () => set(0) }),
		},
		feedbacks: {
			lit: feedback({
				name: 'Lamp is on',
				style: { bgcolor: 0xffcc00 },
				when: () =>
					Effect.map(
						state.read('level'),
						Option.exists((level) => level > 0),
					),
			}),
		},
		presets: {
			off: { name: 'Turn off', text: `Off\n${state.text('level')}`, press: { id: 'off' }, when: { id: 'lit' } },
		},
		reactions: [set(0)],
	}
})
```

| Part             | Purpose                                                                                                |
| ---------------- | ------------------------------------------------------------------------------------------------------ |
| `action`         | `run` does something when a button is pressed                                                          |
| `feedback`       | Changes the look of a button while `when` is true                                                      |
| `value`          | `read` returns a value for the button to work with. It must match the `result` schema                  |
| `options`        | The form fields of a control. Its input is validated and typed from the schema                         |
| `presets`        | Ready-made buttons. `press` names an action, and `when` a `feedback`                                   |
| `reactions`      | Effects that start with the domain, to set initial values or follow a stream. They stop when it closes |
| `refresh('lit')` | Asks Companion to check those feedbacks again, after the variables have been sent                      |

[The counter](src/domains/counter.ts) uses all of them.

**When the device decides which controls exist,** build them with `Domain.dynamic(stream, build)`, as [the sources](src/domains/sources.ts) do. Keep state that has to survive a rebuild outside `build`. An action that is already running finishes, but it can no longer change variables.

## Variables

`variables(schema)` creates typed variables. They remember their latest values, so they can also hold the state of the domain. Return them as `variables`, or Companion never sees them.

```ts
state.update({ level: 5 }) // some of the values
state.update(({ level = 0 }) => ({ level: level + 1 })) // from the current value, with nothing in between
state.publish({ level: 5, muted: false }) // every value
state.read('level') // one value
state.get // all values, once each has been set
```

Reading always gives the latest value. Companion receives only what changed, in batches: the first change at once, and later ones at most every 50 ms. An action sends its changes before it finishes, so the next action on the same button sees them.

Choose another strategy for a domain, or for the whole module with `send` in `Module.define`:

```ts
variables(Meters, { send: Send.every(Duration.millis(200)) })
variables(Fader, { send: Send.whenQuiet(Duration.millis(200)) }) // after a pause, or after 1 second at most
variables(Steps, { send: Send.immediately }) // every change, for triggers that must not miss one
```

You can also write your own. A strategy is a function on the stream of changes, and each element it lets through sends everything that is waiting. This one sends mute at once and the rest at most every 100 ms:

```ts
const urgentMute = (changes: Stream.Stream<Partial<typeof State.Type>>) =>
	Stream.merge(
		changes.pipe(Stream.filter((change) => 'muted' in change)),
		changes.pipe(Send.every(Duration.millis(100))),
	)
```

It can skip elements without losing a value, but it must let one through after the last change.

**With thousands of variables,** prefer `update` and `read`. Their cost does not depend on how many there are. Adding, removing or renaming variables sends the whole list again, so keep the set stable.

## Settings

[BaseConfig](src/config.ts) builds the settings form from a schema. Each `Field` defines an editor and its type together. `ConfigValues` gives the rest of the module the live settings:

```ts
Domain.define({ target: ConfigValues.select(({ target }) => target) }, ({ target }) => ({ … }))
```

- Select only what you need. `target.changes` then skips edits to other settings.
- `target.get` is `Option.none()` while the settings are invalid. The status tells the user which fields to check.
- Use `Field.secret` for credentials.
- To save something the device reported, use `Field.stored` and `settings.update` of the `ConfigValues` service. Read it with `Module.currentConfig` when the form depends on it, for example to fill a dropdown.

## Devices

Describe the messages in [src/device.ts](src/device.ts), and add `Device.provide` to `make`. Every domain can then use it:

```ts
device.receive(Increment) // a Stream of one kind of message
device.send({ command: 'requestSources' }) // fails with ConnectionError while offline
device.request({ command: 'status', id }, { reply: Status, matching: (reply) => reply.id === id })
```

- Subscriptions survive reconnects. Commands are sent in order and never replayed on a new connection.
- A request fails after 5 seconds without a reply, or after its `timeout`. Without `matching`, requests run one at a time and take the first reply of that kind. Prefer an ID if the device supports it.
- Handle messages quickly, because a slow subscriber slows the device down for everybody. One that is stuck for a second loses its oldest messages.

### Connect

`connectTo` selects everything the connection depends on, including credentials. A change to any of it reconnects, and `Option.none()` means offline.

| Protocol       | Use                                                                                         |
| -------------- | ------------------------------------------------------------------------------------------- |
| WebSocket      | `Connection.webSocket` with a URL, or `{ url, headers, protocols, allowSelfSigned }`        |
| TCP            | `Connection.tcp` with `{ host, port, delimiter }`. Messages end with a line feed by default |
| Text, not JSON | `format: 'text'` in `Rpc.Service`. Each schema then decodes from and encodes to a string    |
| UDP or Telnet  | `Network.udp` and `Network.telnet` give you a socket to manage in your own service          |
| Anything else  | Implement `Transport` and pass `device.session(transport)` to `Connection.mount`            |

`allowSelfSigned` accepts any certificate, so offer it as a setting.

### Log in

The device stays offline to every domain until `handshake` succeeds:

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

- `session.next(schema)` waits for something the device sends first.
- The login may take 10 seconds. Raise `handshakeTimeout` when somebody has to confirm on the device.
- If the login saves a new token, read the token with `settings.get` instead of selecting it. Selecting it would reconnect after every login.

### Work that belongs to a connection

Mount controls directly in `make` by default. They stay registered while the device is offline, so people can still edit their buttons.

Use `whileConnected` for work and values that mean nothing without a connection. It runs again on each reconnect, and everything it started stops on disconnect. Messages wait until it returns, so start long-running work with `Effect.forkScoped`. `CurrentConnection` tells it which address it belongs to, and is a type error anywhere else.

### When a connection fails

- Lost connections are retried with increasing delays.
- A failed login waits until the settings are saved again. So does an address that cannot be valid. HTTP status 401 and 403 and close codes 1008, 4401 and 4403 count as a failed login. HTTP status 400, 404 and 426 and close codes 1002 and 1003 count as wrong settings.
- WebSockets are pinged every 15 seconds, so a device that vanished is noticed. For TCP, add a command that the device answers: `heartbeat: { every: Duration.seconds(10), command: 'PING' }` in `Rpc.Service`.
- Messages that do not match the schema are skipped and logged with the reason.

## Statuses and logs

Companion shows the most severe status that is set. The connection and the settings report theirs by themselves. Add your own like this:

```ts
export const signal = Domain.define({ lowSignal: ModuleStatus.create(Status.UnknownWarning) }, ({ lowSignal }) => ({
	name: 'Signal',
	actions: {
		warn: action({ name: 'Report low signal', run: () => lowSignal.set('Input 3 has no signal') }),
		dismiss: action({ name: 'Dismiss warning', run: () => lowSignal.clear }),
	},
}))
```

It clears itself when its domain closes. Use `ModuleStatus.track` for something that moves between statuses.

Log with `Effect.logInfo` and the other Effect loggers. They go to the module's log in Companion.

## Tests

A domain returns typed values, so a test can call its controls without Companion:

```ts
const program = Effect.gen(function* () {
	const { actions, feedbacks, variables } = yield* lamp
	yield* actions.dim.run({ level: 40 })
	assert.deepEqual(yield* variables.read('level'), Option.some(40))
	assert.equal(yield* feedbacks.lit.when({}), true)
})
await Effect.runPromise(program.pipe(Effect.scoped))
```

Provide substitutes for the services a domain uses. [test/api.ts](test/api.ts) has `testDevice` and `testSettings`, and [the counter test](test/counter.test.ts) shows them in use. [test/harness.ts](test/harness.ts) runs a whole module against a real WebSocket or TCP server.

## Check and publish

| Command                       | Purpose                                                           |
| ----------------------------- | ----------------------------------------------------------------- |
| `yarn check`                  | Type-check, lint, verify formatting and run the tests             |
| `yarn check:effect`           | Review Effect diagnostics, including unstable socket API warnings |
| `yarn package`                | Build the distributable archive                                   |
| `yarn companion-module-check` | Validate the module with Companion's tooling                      |

Before publishing, update [package.json](package.json), the [manifest](companion/manifest.json), the [help](companion/HELP.md) and the [tests](test). Run `yarn install` after renaming the package. When you change the options of a published action or feedback, append a migration to [src/upgrades.ts](src/upgrades.ts). Companion tracks them by position, so never reorder or remove one.

Adapted from the [Bitfocus TypeScript template](https://github.com/bitfocus/companion-module-template-ts/tree/25cc99d9a7a1698a1d80a73ea68670a9d7c2d0ad) under the [MIT license](LICENSE).
