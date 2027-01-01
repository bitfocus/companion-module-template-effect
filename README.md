# Companion Effect module template

> [!WARNING]
>
> ## 🚧 Work In Progress
>
> **This template is not ready for production modules.** The API is still changing. Modules you have already created do not get later changes or fixes, so you would have to port them by hand.

Build a [Bitfocus Companion](https://bitfocus.io/companion) module with TypeScript and [Effect 4](https://effect.website). You describe what a button can do, and the template handles the connection, reconnects, validation and cleanup.

```ts
const RequestSources = Action.make('requestSources', {
	name: 'Request sources',
	run: () => RemoteSession.send({ command: 'requestSources' }),
})
export const discovery = Domain.make('Source discovery', {
	actions: [RequestSources],
	presets: [
		Preset.make('requestSources', {
			name: 'Request sources',
			text: 'Request\nsources',
			press: RequestSources.with(),
		}),
	],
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

`main.ts` lists what the module consists of:

```ts
export default Module.make({
	config: ConfigValues,
	upgrades,
	domains: [
		// Always available, so buttons can be edited while the remote is offline.
		counter,
		sources,
		tally,
		discovery,
		// Start with each connection, and stop when it ends.
		RemoteSession.whileConnected([saveInventory, activity]),
	],
})
```

When domains share a service, add its layer. A test can then replace it with a substitute. [The Videohub example](examples/videohub/src/main.ts) does this for the state and the ports of the hub:

```ts
layer: Layer.mergeAll(Hub.layer, HubPorts.layer),
domains: [selection, routing, locks, labels, files, serial, Videohub.whileConnected([sync])],
```

## Domains

A domain describes the controls of one topic. If it needs services or state, it is an Effect that asks for them first:

```ts
const State = Schema.Struct({ level: Schema.Int.annotate({ title: 'Light level' }) })
const LevelOptions = Schema.Struct({ level: Field.integer({ label: 'Level', min: 0, max: 100, default: 100 }) })

export const lamp = Effect.gen(function* () {
	const state = yield* Variables.make(State)
	const set = (level: number) => state.update({ level })

	const Dim = Action.make('dim', { name: 'Set level', options: LevelOptions, run: ({ level }) => set(level) })
	const Off = Action.make('off', { name: 'Turn off', run: () => set(0) })
	const Lit = Feedback.make('lit', {
		name: 'Lamp is on',
		style: { bgcolor: Color.green },
		when: state.changes('level').pipe(Stream.map(({ level }) => level > 0)),
	})

	return Domain.make('Lamp', {
		variables: state,
		actions: [Dim, Off],
		feedbacks: [Lit],
		presets: [
			Preset.make('off', {
				name: 'Turn off',
				text: `Off\n${state.text('level')}`,
				press: Off.with(),
				when: Lit.with(),
			}),
		],
		reactions: [set(0)],
	})
})
```

| Part            | Purpose                                                                                                |
| --------------- | ------------------------------------------------------------------------------------------------------ |
| `Action.make`   | `run` does something when a button is pressed                                                          |
| `Feedback.make` | Changes the look of a button while `when` is true                                                      |
| `Value.make`    | Gives a button the latest value of `from`. It must match the `result` schema                           |
| `options`       | The form fields of a control. Its input is validated and typed from the schema                         |
| `Preset.make`   | A ready-made button. See [Presets](#presets)                                                           |
| `reactions`     | Effects that start with the domain, to set initial values or follow a stream. They stop when it closes |

The first argument is the ID that Companion saves with each button, so never change it in a published module. [The counter](src/domains/counter.ts) uses all of these. List it under `domains` in `main.ts`, in the order people should see them.

### When the device decides

A device often decides how many inputs there are and what they are called. Give the parts that depend on it a stream instead of a list. The rest of the domain keeps running when it changes:

```ts
export const sources = Effect.gen(function* () {
	const { changes } = yield* ConfigValues.select(sourceChoices) // a stream of the sources

	const SelectSource = Action.make('selectSource', {
		name: 'Select source',
		options: Schema.Struct({ source: Field.dropdown({ label: 'Source', choices: changes }) }),
		run: ({ source }) => select(source),
	})

	return Domain.make('Sources', {
		actions: [SelectSource],
		variables: Stream.map(changes, (sources) =>
			sources.map(({ id, label }) => Variable.make(`source_${id}`, { name: `Source ${id}`, value: label })),
		),
		presets: Stream.map(changes, (sources) =>
			sources.map(({ id, label }) =>
				Preset.make(`select_${id}`, {
					name: label,
					text: Variables.text(`source_${id}`),
					press: SelectSource.with({ source: id }),
				}),
			),
		),
	})
})
```

- **Dropdowns:** the default is the first choice, unless you give a `default`. An action or feedback is hidden while its dropdown has nothing to choose from. A button whose choice disappears turns off, and continues when it is back.
- **Variables:** `value` is [a plain value or a stream](#variables-that-the-device-decides).
- **Actions and feedbacks** can be a stream as well, for a device that decides which ones there are. Most modules only need live choices. An action that is already running finishes, also when it is no longer in the list.
- Companion gets the whole list again when names or choices change, so use these streams for what a device _has_. For what it is _doing_, use the values of variables and feedbacks.

[The sources](src/domains/sources.ts) are a complete example.

### Presets

A preset uses the actions and feedbacks of its own domain. `with` chooses their options:

```ts
Preset.make('level', {
	name: 'Light level',
	group: 'Rotary encoders', // presets in the same group are listed together
	text: `Level\n${state.text('level')}`,
	press: Off.with(),
	rotateLeft: Step.with({ by: -5 }),
	rotateRight: Step.with({ by: 5 }),
	when: Lit.with(),
})
```

- Use `release` with `press` for a button that works only while somebody holds it.
- Each of them takes one or a list. When several feedbacks in `when` are true, the last one decides the look.

## Feedbacks

A feedback is a subscription to a value. `when` is a stream of true and false, and `from` in `Value.make` is a stream of values. With options, it is a function that starts a stream for each button:

```ts
const SourceSelected = Feedback.make('sourceSelected', {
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
- Until the first value arrives, a feedback is false and a value is null. A `PubSub` or plain messages have no current value, so a new button would wait for the next one. Keep such state in variables or a `LiveMap`, or fetch the first value with `Live.from`.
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

`Variables.make(schema)` creates typed variables. They remember their latest values, so they can also hold the state of the domain. Return them as `variables`, or Companion never sees them. `state.text('level')` shows one in the text of a preset, and `Variables.text('level')` one from another domain. When the device decides which ones exist, [use `Variable.make`](#variables-that-the-device-decides) instead.

```ts
state.update({ level: 5 }) // some of the values
state.update(({ level = 0 }) => ({ level: level + 1 })) // from the current value, with nothing in between
state.publish({ level: 5, muted: false }) // every value
state.read('level') // one value
state.changes('level', 'muted') // a stream, starting with the current values once both are set
state.get // all values, once each has been set
```

Reading always gives the latest value. Companion receives only what changed, in batches: the first change at once, and later ones at most every 50 ms. An action sends its changes before it finishes, so the next action on the same button sees them.

Choose another strategy for a domain, or for the whole module with `send` in `Module.make`:

```ts
Variables.make(Meters, { send: Send.every(Duration.millis(200)) })
Variables.make(Fader, { send: Send.whenQuiet(Duration.millis(200)) }) // after a pause, or after 1 second at most
Variables.make(Steps, { send: Send.immediately }) // every change, for triggers that must not miss one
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

### Variables that the device decides

`Variable.make` describes one variable. Give `variables` a list of them, or a stream when the list can change. There are two ways to say what each one shows:

```ts
// A plain value, when it comes with the list
variables: Stream.map(inputs, (inputs) =>
	inputs.map(({ id, label }) => Variable.make(`input_${id}`, { name: `Label of input ${id}`, value: label })),
)

// A stream, when it changes while the list stays the same. Here `level(id)` is a stream of numbers.
variables: Stream.map(inputs, (inputs) =>
	inputs.map(({ id }) => Variable.make(`level_${id}`, { name: `Level of input ${id}`, value: level(id) })),
)
```

One list can have both. Companion hears about the names only when the list changes, and otherwise only about the values that changed. With a stream, a change to one value leaves the other variables alone. A new list starts its streams again, so leave out of the list what only a value needs, such as the label of a routed input. It works like `when` in a feedback: it starts again after a failure, and the variable is empty until then. [The routes of the Videohub](examples/videohub/src/domains/routing.ts) are an example.

**With thousands of variables,** prefer `update` and `read`. Their cost does not depend on how many there are. Adding, removing or renaming variables sends the whole list again, so do that only when the device itself changes.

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
export class RemoteSession extends Session.Service<RemoteSession>()('example/RemoteSession', {
	connect: ConfigValues.read(({ url }) => Option.map(url, Transport.webSocket)),
	incoming: Schema.Union([Discovery, Increment, Tally]),
	outgoing: Schema.Union([Schema.Struct({ command: Schema.Literal('requestSources') }), TallyCommand]),
}) {}
```

Add it to the domains of the module. `whileConnected` connects when the settings allow it, reconnects when needed, and runs these domains as long as each session lasts:

```ts
domains: [counter, RemoteSession.whileConnected([saveInventory, activity])],
```

Without domains it only keeps the remote connected, so other domains can use it.

### Use the session

There are two ways, depending on how long something should live:

```ts
// The whole domain belongs to a session. It starts and stops with it.
export const levels = Effect.gen(function* () {
	const session = yield* RemoteSession
	return Domain.make('Levels', { reactions: [Stream.runForEach(session.receive(Increment), show)] })
})

// The domain is always there. Only this action needs a session, and reports it when there is none.
run: () => RemoteSession.send({ command: 'requestSources' })
```

- **Prefer domains that are always there.** People can then edit their buttons while the remote is offline. List them under `domains` in `main.ts`.
- Give a domain to `whileConnected` when it means nothing without a connection. Listing it anywhere else is a type error.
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
// The remote only reports the sources that somebody is watching.
export const tally = Effect.gen(function* () {
	const watch = yield* RemoteSession.subscription((session, source: SourceId) => {
		const matching = (tally: Tally) => tally.source === source
		return {
			subscribe: session.send({ command: 'watchTally', source }),
			initial: session.request({ command: 'getTally', source }, { reply: Tally, matching }),
			updates: Tally,
			matching,
			unsubscribe: session.send({ command: 'unwatchTally', source }),
		}
	})

	const SourceLive = Feedback.make('sourceLive', {
		name: 'Source is live',
		options: TallyOptions,
		style: { bgcolor: Color.red, color: Color.white },
		when: ({ source }) => watch(source).pipe(Stream.map(Option.exists(({ live }) => live))),
	})
	return Domain.make('Tally', { feedbacks: [SourceLive] })
})
```

`watch(source)` is then a stream of the latest tally, or `None`:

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
class Mixer extends Session.Service<Mixer>()('example/Mixer', {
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
	const Warn = Action.make('warn', {
		name: 'Report low signal',
		run: () => lowSignal.set('Input 3 has no signal'),
	})
	const Dismiss = Action.make('dismiss', { name: 'Dismiss warning', run: () => lowSignal.clear })
	return Domain.make('Signal', { actions: [Warn, Dismiss] })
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
