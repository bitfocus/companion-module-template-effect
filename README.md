# Companion Effect module template

> [!WARNING]
>
> ## 🚧 Work In Progress
>
> **This template is not ready for production modules.** The API is still changing. Modules you have already created do not get later changes or fixes, so you would have to port them by hand.

Build a [Bitfocus Companion](https://bitfocus.io/companion) module with TypeScript and [Effect 4](https://effect.website). You describe what a button can do, and the template handles the connection, reconnects, validation and cleanup.

```ts
export const discovery = domain({
	name: 'Source discovery',
	actions: {
		requestSources: action({
			name: 'Request sources',
			run: () => RemoteSession.send({ command: 'requestSources' }),
		}),
	},
	presets: {
		requestSources: { name: 'Request sources', text: 'Request\nsources', press: { id: 'requestSources' } },
	},
})
```

[Run the example](#run-the-example) · [Find your way around](#find-your-way-around) · [Domains](#domains) · [Feedbacks](#feedbacks) · [Variables](#variables) · [Settings](#settings) · [Sessions](#sessions) · [Statuses and logs](#statuses-and-logs) · [Tests](#tests) · [Publish](#check-and-publish)

## Run the example

You need Node.js 26.13 or a newer 26.x release, and a Companion build with the Node 26 runtime. Corepack selects the right Yarn version. If it is missing, run `npm install --global corepack` and `corepack enable`.

1. Click **Use this template** on GitHub and clone your repository into a subfolder of your [Companion development folder](https://companion.free/for-developers/module-development/home/).
2. Point the Companion launcher at the parent folder.
3. In the cloned repository, run `yarn install` and `yarn build`. Use `yarn dev` to rebuild on save.
4. Add **Example → Effect Counter** in Companion. Leave the URL blank, set **Target count** to 3 and drag **Count up** onto a button. Press it three times to turn it green.

Set **Manual source count** to 4 to try the source selector offline. The [module help](companion/HELP.md) has WebSocket messages for testing live updates and discovery.

## Find your way around

| File                                           | What it holds                                                          |
| ---------------------------------------------- | ---------------------------------------------------------------------- |
| [src/main.ts](src/main.ts)                     | What the module consists of                                            |
| [src/config.ts](src/config.ts)                 | The settings form                                                      |
| [src/remote-session.ts](src/remote-session.ts) | Where the remote is, and the messages it sends and understands         |
| [src/colors.ts](src/colors.ts)                 | The colors that buttons use                                            |
| [src/domains](src/domains)                     | Actions, feedbacks, variables and presets, one file per topic          |
| [src/upgrades.ts](src/upgrades.ts)             | Migrations for buttons people have already saved                       |
| [src/module-api](src/module-api)               | The adapter around the Companion SDK. You should not need to change it |

[The Videohub example](examples/videohub/README.md) is a complete module for a real device. Delete `examples` when you do not need it.

`main.ts` describes the whole module:

```ts
export const make = Effect.all(
	[
		// Always available, so buttons can be edited while the remote is offline.
		Domain.mount([counter, sources, tally, discovery]),
		// Starts with each session, and stops when it ends.
		Session.supervise({ rpc: RemoteSession, domains: [saveInventory, activity] }),
	],
	{ discard: true },
)

export default Module.define({ config: ConfigValues, upgrades, make })
```

## Domains

A domain describes the controls of one topic with `domain({ … })`. If it needs services or state, it is an Effect that asks for them first:

```ts
const State = Schema.Struct({ level: Schema.Int.annotate({ title: 'Light level' }) })
const Level = Schema.Struct({ level: Field.integer({ label: 'Level', min: 0, max: 100, default: 100 }) })

export const lamp = Effect.gen(function* () {
	const state = yield* variables(State)
	const set = (level: number) => state.update({ level })

	return domain({
		name: 'Lamp',
		variables: state,
		actions: {
			dim: action({ name: 'Set level', options: Level, run: ({ level }) => set(level) }),
			off: action({ name: 'Turn off', run: () => set(0) }),
		},
		feedbacks: {
			lit: feedback({
				name: 'Lamp is on',
				style: { bgcolor: Color.green },
				when: state.changes('level').pipe(Stream.map(({ level }) => level > 0)),
			}),
		},
		presets: {
			off: { name: 'Turn off', text: `Off\n${state.text('level')}`, press: { id: 'off' }, when: { id: 'lit' } },
		},
		reactions: [set(0)],
	})
})
```

| Part        | Purpose                                                                                                |
| ----------- | ------------------------------------------------------------------------------------------------------ |
| `action`    | `run` does something when a button is pressed                                                          |
| `feedback`  | Changes the look of a button while `when` is true                                                      |
| `value`     | Gives a button the latest value of `from`. It must match the `result` schema                           |
| `options`   | The form fields of a control. Its input is validated and typed from the schema                         |
| `presets`   | Ready-made buttons. `press` names an action, and `when` a `feedback`. See [Presets](#presets)          |
| `reactions` | Effects that start with the domain, to set initial values or follow a stream. They stop when it closes |

[The counter](src/domains/counter.ts) uses all of them.

**When the device decides which controls exist,** build them with `Domain.dynamic(stream, build)`, as [the sources](src/domains/sources.ts) do. Keep state that has to survive a rebuild outside `build`. An action that is already running finishes, but it can no longer change variables.

### Presets

A preset can do something for each gesture, and the types check that the actions exist and have the options they need:

```ts
level: {
	name: 'Light level',
	group: 'Rotary encoders', // presets in the same group are listed together
	text: `Level\n${state.text('level')}`,
	press: { id: 'off' },
	rotateLeft: { id: 'step', options: { by: -5 } },
	rotateRight: { id: 'step', options: { by: 5 } },
	when: { id: 'lit' },
}
```

- Use `release` with `press` for a button that works only while somebody holds it.
- Each of them takes one or a list. When several feedbacks in `when` are true, the last one decides the look.

## Feedbacks

A feedback is a subscription to a value. `when` is a stream of true and false, and `from` in a `value` is a stream of values. With options, it is a function that starts a stream for each button:

```ts
sourceSelected: feedback({
	name: 'Source selected',
	options,
	style: { bgcolor: Color.blue },
	when: ({ source }) => SubscriptionRef.changes(selected).pipe(Stream.map(Option.contains(source))),
})
```

Any stream can drive it:

| To follow                                      | Use                                                           |
| ---------------------------------------------- | ------------------------------------------------------------- |
| Variables                                      | `state.changes('level', 'muted')`                             |
| Settings                                       | `changes` of `yield* ConfigValues.select(...)`                |
| State that is not a variable                   | `SubscriptionRef.changes(ref)`                                |
| One of many, such as the source on an output   | `follow(key)` of a `LiveMap`                                  |
| A value that the remote reports when asked     | [`RemoteSession.subscription`](#follow-a-value-on-the-remote) |
| A value that is fetched and updated separately | [`Live.from`](#fetch-first-then-follow)                       |
| Something that has to be polled                | `Stream.fromEffectRepeat` with `Stream.schedule`              |
| Several of these                               | `Stream.zipLatestWith` or `Stream.merge`                      |

- **Follow only what the button shows.** With a `LiveMap`, a change to one output wakes only the buttons for that output. With a whole list in one `SubscriptionRef`, every change wakes every button:

    ```ts
    // Made once with: yield* LiveMap.make<OutputId, InputId>()
    // Updated with: routes.set([[output, input]])
    when: ({ input, output }) => routes.follow(output).pipe(Stream.map(Option.contains(input)))
    ```

- Companion hears only about the buttons whose result changed, after the variables that changed with them.
- The stream stops when the button is removed or its domain closes. It starts again when somebody edits the options.
- Until the first value arrives, a `feedback` is false and a `value` is null. A `PubSub` or plain messages have no current value, so a new button would wait for the next one. Keep such state in variables or a `LiveMap`, or fetch the first value with `Live.from`.
- A stream that fails logs a warning, turns the button off and is started again with increasing delays.

### Fetch first, then follow

`Live.from` follows a value that you fetch from one place and get updates for from another, such as an HTTP request and a `PubSub`:

```ts
when: ({ input }) =>
	Live.from({
		initial: fetchMute(input), // any Effect
		updates: Stream.fromPubSub(mutes).pipe(Stream.filter((mute) => mute.input === input)),
	}).pipe(Stream.map(({ on }) => on))
```

It listens before it fetches, so nothing is missed in between. An update that arrives during the fetch is shown at once, and the fetched value is dropped. If the fetch fails before any update, the stream fails and the feedback tries again.

When both come from a session, use [`RemoteSession.subscription`](#follow-a-value-on-the-remote) instead. It also shares one subscription between buttons, and starts again after a reconnect.

## Variables

`variables(schema)` creates typed variables. They remember their latest values, so they can also hold the state of the domain. Return them as `variables`, or Companion never sees them. `state.text('level')` shows one in the text of a preset, and `variableText('level')` one from another domain.

```ts
state.update({ level: 5 }) // some of the values
state.update(({ level = 0 }) => ({ level: level + 1 })) // from the current value, with nothing in between
state.publish({ level: 5, muted: false }) // every value
state.read('level') // one value
state.changes('level', 'muted') // a stream, starting with the current values once both are set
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

[BaseConfig](src/config.ts) builds the settings form from a schema. Each `Field` defines an editor and its type together. Anything that needs the settings asks for `ConfigValues`:

```ts
const program = Effect.gen(function* () {
	const now = yield* ConfigValues.read(({ target }) => target)
	const target = yield* ConfigValues.select(({ target }) => target) // follow it with target.changes
})
```

- `read` fails while the settings are invalid. The status tells the user which fields to check.
- `changes` starts with the current value, and skips edits to other settings.
- Use `Field.secret` for credentials.
- To save something the remote reported, use `Field.stored`, and `settings.update` of `yield* ConfigValues`. Read it with `Module.currentConfig` when the form depends on it, for example to fill a dropdown.

## Sessions

A session is one connection to the remote. [src/remote-session.ts](src/remote-session.ts) describes it in one place: where to connect, and the messages in both directions.

```ts
// Where the remote is, what it can say, and what we can ask of it.
export class RemoteSession extends Rpc.Session<RemoteSession>()('example/RemoteSession', {
	connect: ConfigValues.read(({ url }) => Option.map(url, Transport.webSocket)),
	incoming: Schema.Union([Discovery, Increment]),
	outgoing: Schema.Struct({ command: Schema.Literal('requestSources') }),
}) {}
```

`Session.supervise` keeps it connected. It gives each new session to its domains, and closes them when the session ends.

```ts
Session.supervise({ rpc: RemoteSession, domains: [saveInventory, activity] })
```

### Use the session

There are two ways, depending on how long something should live:

```ts
// The whole domain belongs to a session. It starts and stops with it.
export const levels = Effect.gen(function* () {
	const session = yield* RemoteSession
	return domain({ name: 'Levels', reactions: [Stream.runForEach(session.receive(Increment), show)] })
})

// The domain is always there. Only this action needs a session, and reports it when there is none.
run: () => RemoteSession.send({ command: 'requestSources' })
```

- **Prefer domains that are always there.** People can then edit their buttons while the remote is offline. Mount them with `Domain.mount`.
- Give a domain to the supervisor when it means nothing without a connection. Mounting it anywhere else is a type error.
- `session.address` tells where it is connected, and `session.login` what the login returned.
- `RemoteSession.receive` follows messages across reconnects. `session.receive` ends with the session.
- Commands are sent in order and never replayed on a new connection. They fail with `ConnectionError` while offline.

`request` waits for a reply:

```ts
RemoteSession.request({ command: 'status', id }, { reply: Status, matching: (reply) => reply.id === id })
```

It fails after 5 seconds without one, or after its `timeout`. Without `matching`, requests run one at a time and take the first reply of that kind. Prefer an ID if the remote supports it.

Handle messages quickly, because a slow subscriber slows the remote down for everybody. One that is stuck for a second loses its oldest messages.

### Follow a value on the remote

Many remotes report a value only after you subscribe to it, and you have to fetch the current one yourself. [The tally](src/domains/tally.ts) describes that once for every source:

```ts
const watch =
	yield *
	RemoteSession.subscription((session, source: SourceId) => {
		const matching = (tally: Tally) => tally.source === source
		return {
			subscribe: session.send({ command: 'watchTally', source }),
			initial: session.request({ command: 'getTally', source }, { reply: Tally, matching }),
			updates: Tally,
			matching,
			unsubscribe: session.send({ command: 'unwatchTally', source }),
		}
	})
```

`watch(source)` is then a stream for a feedback:

```ts
when: ({ source }) => watch(source).pipe(Stream.map(Option.exists(({ live }) => live)))
```

- It is `None` until the value is known, and again while the remote is offline.
- It subscribes and fetches again after every reconnect.
- Buttons that follow the same source share one subscription. It ends a second after the last one is gone.
- It listens before it asks, and an update from before the reply never replaces it.
- Everything except `updates` is optional. If the reply to the subscription already has the value, make that request `initial` and leave out `subscribe`.

### Connect

`connect` returns a transport, or `Option.none()` to stay offline. The session reconnects when it leads somewhere else.

| Protocol       | Use                                                                                        |
| -------------- | ------------------------------------------------------------------------------------------ |
| WebSocket      | `Transport.webSocket` with a URL, or `{ url, headers, protocols, allowSelfSigned }`        |
| TCP            | `Transport.tcp` with `{ host, port, delimiter }`. Messages end with a line feed by default |
| Text, not JSON | `format: 'text'`. Each schema then decodes from and encodes to a string                    |
| UDP or Telnet  | `Network.udp` and `Network.telnet` give you a socket to manage in your own service         |
| Anything else  | Return any object with the shape of `Transport`                                            |

`allowSelfSigned` accepts any certificate, so offer it as a setting.

### Log in

Add `login`. No domain can use the session before it succeeds, and its result becomes `session.login`.

```ts
class Mixer extends Rpc.Session<Mixer>()('example/Mixer', {
	connect: ConfigValues.read(({ url }) => Option.map(url, Transport.webSocket)),
	incoming: LoginResult,
	outgoing: Login,
	dependsOn: ConfigValues.read(({ password }) => password),
	login: Effect.fn('Mixer.login')(function* (session) {
		const password = yield* ConfigValues.read((config) => Redacted.value(config.password))
		const { ok, firmware } = yield* session.request({ password }, { reply: LoginResult })
		if (!ok) {
			return yield* new ConnectionError({ kind: 'authentication', message: 'Wrong password' })
		}
		return { firmware }
	}),
}) {}
```

- `dependsOn` reconnects when something else changes, such as the password. Leave out a token that the login itself saves, or it would reconnect after every login.
- `session.next(schema)` waits for something the remote sends first.
- The login may take 10 seconds. Raise `loginTimeout` when somebody has to confirm on the device.

### When a connection fails

- Lost connections are retried with increasing delays.
- A failed login waits until the settings are saved again. So does an address that cannot be valid. HTTP status 401 and 403 and close codes 1008, 4401 and 4403 count as a failed login. HTTP status 400, 404 and 426 and close codes 1002 and 1003 count as wrong settings.
- WebSockets are pinged every 15 seconds, so a remote that vanished is noticed. For TCP, add a command that it answers: `heartbeat: { every: Duration.seconds(10), command: 'PING' }`. If its reply looks like the one to a request, name it with `reply`, so the two are never mixed up.
- Messages that do not match the schema are skipped and logged with the reason.

## Statuses and logs

Companion shows the most severe status that is set. The connection and the settings report theirs by themselves. Add your own like this:

```ts
export const signal = Effect.gen(function* () {
	const lowSignal = yield* ModuleStatus.create(Status.UnknownWarning)
	return domain({
		name: 'Signal',
		actions: {
			warn: action({ name: 'Report low signal', run: () => lowSignal.set('Input 3 has no signal') }),
			dismiss: action({ name: 'Dismiss warning', run: () => lowSignal.clear }),
		},
	})
})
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
	assert.deepEqual(yield* Stream.runHead(feedbacks.lit.when({})), Option.some(true))
})
await Effect.runPromise(program.pipe(Effect.scoped))
```

Provide substitutes for the services a domain uses. [test/api.ts](test/api.ts) has `testSession`, `testSettings` and `testModule`, and [the counter test](test/counter.test.ts) shows them in use. [test/harness.ts](test/harness.ts) runs a whole module against a real WebSocket or TCP server.

## Check and publish

| Command                       | Purpose                                                           |
| ----------------------------- | ----------------------------------------------------------------- |
| `yarn check`                  | Type-check, lint, verify formatting and run the tests             |
| `yarn check:effect`           | Review Effect diagnostics, including unstable socket API warnings |
| `yarn package`                | Build the distributable archive                                   |
| `yarn companion-module-check` | Validate the module with Companion's tooling                      |

Before publishing, update [package.json](package.json), the [manifest](companion/manifest.json), the [help](companion/HELP.md) and the [tests](test). Run `yarn install` after renaming the package. When you change the options of a published action or feedback, append a migration to [src/upgrades.ts](src/upgrades.ts). Companion tracks them by position, so never reorder or remove one.

Adapted from the [Bitfocus TypeScript template](https://github.com/bitfocus/companion-module-template-ts/tree/25cc99d9a7a1698a1d80a73ea68670a9d7c2d0ad) under the [MIT license](LICENSE).
