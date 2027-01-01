import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Deferred, Effect, Layer, Option, Schema } from 'effect'
import { BaseConfig } from '../src/config.ts'
import {
	ConnectionError,
	Domain,
	Field,
	Module,
	ModuleStatus,
	Status,
	Session,
	type Transport,
	type SendStrategy,
	Action,
	Variables,
} from '../src/module-api/index.ts'
import { mount } from '../src/module-api/domain.ts'
import { makeSupervisor, type Attempt } from '../src/module-api/session.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'
import { mounted } from './api.ts'
import { startModule } from './harness.ts'

type Live = Layer.Layer<never, never, Runtime>

const start = (
	t: TestContext,
	layer: Live,
	config: Parameters<typeof Module.configValues>[0] = BaseConfig,
	send?: SendStrategy,
) => startModule(t, toCompanion({ config: Module.configValues(config), main: layer, send }))

const settle = async () => {
	for (let turn = 0; turn < 20; turn++) {
		await setImmediate()
	}
}

const runs = (name: string, run: Effect.Effect<void>) =>
	Domain.make(name, { actions: [Action.make('run', { name, run: () => run })] })

// A session over a transport that the test controls.
const connect = (open: Transport['open']) => {
	class Remote extends Session.Service<Remote>()('test/Remote', {
		connect: Effect.succeed({ key: 'test', open }),
		incoming: Schema.Struct({ amount: Schema.Int }),
		outgoing: Schema.String,
	}) {}
	return mounted(Remote.whileConnected())
}
// Skips the RPC, for tests that are only about the supervisor.
const attempt = (listen: Effect.Effect<void, ConnectionError>): Attempt<undefined> => ({
	identity: 'test',
	open: Effect.succeed({ session: undefined, listen }),
})

await test('a module without a connection reports that it is ready', async (t) => {
	const { instance, statuses } = start(t, Layer.empty)
	await instance.init({}, true)
	assert.deepEqual(statuses, [[Status.Ok, null]])
})

await test('a module that already reported a status keeps it', async (t) => {
	const layer = Layer.effectDiscard(
		ModuleStatus.create(Status.UnknownWarning).pipe(Effect.flatMap((item) => item.set('Low signal'))),
	)
	const { instance, statuses } = start(t, layer)
	await instance.init({}, true)
	assert.deepEqual(statuses, [[Status.UnknownWarning, 'Low signal']])
})

await test('a module with a connection never looks ready before it has connected', async (t) => {
	const layer = connect(Effect.never)
	const { instance, statuses } = start(t, layer)
	await instance.init({}, true)
	await settle()
	assert.deepEqual(statuses, [[Status.Connecting, null]])
})

await test('invalid settings name each field without revealing its value', async (t) => {
	const config = Effect.succeed(
		Schema.Struct({
			port: Field.integer({ label: 'Port', min: 1, max: 9, default: 1 }),
			key: Field.secret({ label: 'API key', regex: '/^a+$/' }),
			host: Field.text({ label: 'Host', default: 'a' }),
		}),
	)
	const { instance, statuses, logs } = start(t, Layer.empty, config)
	await instance.init({ port: 12 }, true, { key: 'hunter2' })
	assert.deepEqual(statuses, [[Status.BadConfig, 'Check these settings: Port, API key.']])
	assert.equal(logs.length, 1)
	assert.match(logs[0], /^warn .*Port.*between 1 and 9.*API key/s)
	assert.doesNotMatch(logs[0], /hunter2|Host/)
	await instance.configUpdated({ port: 2 }, { key: 'aa' })
	assert.deepEqual(statuses.at(-1), [Status.Ok, null])
})

await test('a crash while mounting session controls is logged with its cause', async (t) => {
	const layer = Layer.effectDiscard(
		Effect.gen(function* () {
			yield* mount([runs('First', Effect.void)])
			const connection = yield* makeSupervisor(() => mount([runs('Second', Effect.void)]))
			yield* connection.replace(Option.some(attempt(Effect.never)))
		}),
	)
	const { instance, statuses, logs } = start(t, layer)
	await instance.init({}, true)
	await settle()
	assert.equal(statuses.at(-1)?.[0], Status.ConnectionFailure)
	assert.match(logs.join('\n'), /^error .*Duplicate action id "run"/m)
})

await test('a rejected device message is logged with the reason', async (t) => {
	const open = Effect.succeed({
		listen: (receive: (message: string) => Effect.Effect<void>) =>
			Effect.forEach(['{', '{"amount":"3"}'], receive).pipe(Effect.andThen(Effect.never)),
		write: () => Effect.void,
	})
	const { instance, logs } = start(t, connect(open))
	await instance.init({}, true)
	await settle()
	const rejected = logs.filter((line) => line.startsWith('warn'))
	assert.equal(rejected.length, 2)
	assert.match(rejected[0], /valid JSON/)
	assert.match(rejected[1], /Expected number.*amount/s)
})

await test('an action interrupted by a disconnect ends with a clear warning', async (t) => {
	const dropped = await Effect.runPromise(Deferred.make<void, ConnectionError>())
	const layer = Layer.effectDiscard(
		Effect.gen(function* () {
			const connection = yield* makeSupervisor(() => mount([runs('Slow', Effect.never)]))
			yield* connection.replace(Option.some(attempt(Deferred.await(dropped))))
		}),
	)
	const { instance, logs, press } = start(t, layer)
	await instance.init({}, true)
	await settle()
	const pending = press('run')
	await settle()
	await Effect.runPromise(Deferred.fail(dropped, new ConnectionError({ kind: 'transient', message: 'Gone' })))
	assert.equal(await pending, undefined)
	assert.match(logs.join('\n'), /^warn .*stopped before it finished.*endpoint=run/m)
})

await test('variables that a domain forgets to return are reported', async (t) => {
	const forgetful = Effect.map(Variables.make(Schema.Struct({ level: Schema.Int })), (state) =>
		Domain.make('Lamp', {
			reactions: [state.publish({ level: 1 })],
		}),
	)
	const { instance } = start(t, mounted(forgetful))
	await assert.rejects(instance.init({}, true), /Domain "Lamp" creates variables but does not return them/)
})

await test('the module chooses how variables are sent, also for domains of a connection', async (t) => {
	const strategies: string[] = []
	const send: SendStrategy = (changes) => {
		strategies.push('used')
		return changes
	}
	const lamp = (name: string) =>
		Effect.map(Variables.make(Schema.Struct({ [name]: Schema.Int })), (state) =>
			Domain.make(name, {
				variables: state,
			}),
		)
	const layer = Layer.effectDiscard(
		Effect.gen(function* () {
			yield* mount([lamp('always')])
			const connection = yield* makeSupervisor(() => mount([lamp('session')]))
			yield* connection.replace(Option.some(attempt(Effect.never)))
		}),
	)
	const { instance } = start(t, layer, BaseConfig, send)
	await instance.init({}, true)
	await settle()
	assert.deepEqual(strategies, ['used', 'used'])
})
