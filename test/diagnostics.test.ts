import assert from 'node:assert/strict'
import { test, type TestContext } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Deferred, Effect, Option, Schema } from 'effect'
import { BaseConfig } from '../src/config.ts'
import { Device } from '../src/device.ts'
import {
	ConnectionError,
	Domain,
	Field,
	Module,
	ModuleStatus,
	Status,
	type Transport,
	action,
	variables,
	type SendStrategy,
} from '../src/module-api/index.ts'
import { makeSupervisor } from '../src/module-api/connection.ts'
import { toCompanion, type Runtime } from '../src/module-api/instance.ts'

type Make = Effect.Effect<void, never, Runtime>

// A module as its author sees it, with everything it tells the host.
function start(
	t: TestContext,
	make: Make,
	config: Parameters<typeof Module.configValues>[0] = BaseConfig,
	send?: SendStrategy,
) {
	const { Instance } = toCompanion({ config: Module.configValues(config), make, send })
	const statuses: unknown[][] = []
	const logs: string[] = []
	const actions: Record<string, { callback: (event: object, context: object) => Promise<unknown> }> = {}
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		setActionDefinitions: (next: typeof actions) => Object.assign(actions, next),
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setVariableValues() {},
		setPresetDefinitions() {},
		updateStatus: (...report: unknown[]) => statuses.push(report),
	})
	t.after(() => instance.destroy())
	t.mock.method(instance, 'log', (level: string, message: string) => {
		if (level !== 'debug') {
			logs.push(level + ' ' + message)
		}
	})
	return { instance, statuses, logs, actions }
}

const settle = async () => {
	for (let turn = 0; turn < 20; turn++) {
		await setImmediate()
	}
}

const runs = (name: string, run: Effect.Effect<void>) =>
	Domain.define({}, () => ({ name, actions: { run: action({ name, run: () => run }) } }))

const connect = (transport: Pick<Transport, 'open'>, whileConnected = Effect.void as Effect.Effect<void>) =>
	Effect.gen(function* () {
		const device = yield* Device
		const connection = yield* makeSupervisor({ whileConnected })
		yield* connection.replace(Option.some(device.session({ key: 'test', ...transport })))
	})
const idle = Effect.succeed({ listen: () => Effect.never, write: () => Effect.void })

await test('a module without a connection reports that it is ready', async (t) => {
	const { instance, statuses } = start(t, Effect.void)
	await instance.init({}, true)
	assert.deepEqual(statuses, [[Status.Ok, null]])
})

await test('a module that already reported a status keeps it', async (t) => {
	const make = ModuleStatus.create(Status.UnknownWarning).pipe(Effect.flatMap((item) => item.set('Low signal')))
	const { instance, statuses } = start(t, make)
	await instance.init({}, true)
	assert.deepEqual(statuses, [[Status.UnknownWarning, 'Low signal']])
})

await test('a module with a connection never looks ready before it has connected', async (t) => {
	const make = connect({ open: Effect.never }).pipe(Device.provide)
	const { instance, statuses } = start(t, make)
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
	const { instance, statuses, logs } = start(t, Effect.void, config)
	await instance.init({ port: 12 }, true, { key: 'hunter2' })
	assert.deepEqual(statuses, [[Status.BadConfig, 'Check these settings: Port, API key.']])
	assert.equal(logs.length, 1)
	assert.match(logs[0], /^warn .*Port.*between 1 and 9.*API key/s)
	assert.doesNotMatch(logs[0], /hunter2|Host/)
	await instance.configUpdated({ port: 2 }, { key: 'aa' })
	assert.deepEqual(statuses.at(-1), [Status.Ok, null])
})

await test('a crash while mounting session controls is logged with its cause', async (t) => {
	const make = Effect.gen(function* () {
		yield* Domain.mount([runs('First', Effect.void)])
		const connection = yield* makeSupervisor({ whileConnected: Domain.mount([runs('Second', Effect.void)]) })
		yield* connection.replace(Option.some({ key: 'test', open: Effect.succeed({ listen: Effect.never }) }))
	})
	const { instance, statuses, logs } = start(t, make)
	await instance.init({}, true)
	await settle()
	assert.equal(statuses.at(-1)?.[0], Status.ConnectionFailure)
	assert.match(logs.join('\n'), /^error .*Duplicate action id "run"/m)
})

await test('a device that closed too early is reported instead of dropping its messages', async (t) => {
	const { instance, statuses, logs } = start(
		t,
		connect({ open: idle }).pipe(Effect.provideServiceEffect(Device, Effect.scoped(Device.make))),
	)
	await instance.init({}, true)
	await settle()
	assert.equal(statuses.at(-1)?.[0], Status.ConnectionFailure)
	assert.match(logs.join('\n'), /^error .*Device\.provide/m)
})

await test('a rejected device message is logged with the reason', async (t) => {
	const open = Effect.succeed({
		listen: (receive: (message: string) => Effect.Effect<void>) =>
			Effect.forEach(['{', '{"amount":"3"}'], receive).pipe(Effect.andThen(Effect.never)),
		write: () => Effect.void,
	})
	const { instance, logs } = start(t, connect({ open }).pipe(Device.provide))
	await instance.init({}, true)
	await settle()
	const rejected = logs.filter((line) => line.startsWith('warn'))
	assert.equal(rejected.length, 2)
	assert.match(rejected[0], /valid JSON/)
	assert.match(rejected[1], /Expected number.*amount/s)
})

await test('an action interrupted by a disconnect ends with a clear warning', async (t) => {
	const dropped = await Effect.runPromise(Deferred.make<void, ConnectionError>())
	const make = Effect.gen(function* () {
		const connection = yield* makeSupervisor({ whileConnected: Domain.mount([runs('Slow', Effect.never)]) })
		yield* connection.replace(
			Option.some({ key: 'test', open: Effect.succeed({ listen: Deferred.await(dropped) }) }),
		)
	})
	const { instance, logs, actions } = start(t, make)
	await instance.init({}, true)
	await settle()
	const pending = actions.run.callback({ actionId: 'run', options: {}, id: 'a', controlId: 'b' }, {})
	await settle()
	await Effect.runPromise(Deferred.fail(dropped, new ConnectionError({ kind: 'transient', message: 'Gone' })))
	assert.equal(await pending, undefined)
	assert.match(logs.join('\n'), /^warn .*stopped before it finished.*endpoint=run/m)
})

await test('variables that a domain forgets to return are reported', async (t) => {
	const forgetful = Domain.define({ state: variables(Schema.Struct({ level: Schema.Int })) }, ({ state }) => ({
		name: 'Lamp',
		reactions: [state.publish({ level: 1 })],
	}))
	const { instance } = start(t, Domain.mount([forgetful]))
	await assert.rejects(instance.init({}, true), /Domain "Lamp" creates variables but does not return them/)
})

await test('the module chooses how variables are sent, also for domains of a connection', async (t) => {
	const strategies: string[] = []
	const send: SendStrategy = (changes) => {
		strategies.push('used')
		return changes
	}
	const lamp = (name: string) =>
		Domain.define({ state: variables(Schema.Struct({ [name]: Schema.Int })) }, ({ state }) => ({
			name,
			variables: state,
		}))
	const make = Effect.gen(function* () {
		yield* Domain.mount([lamp('always')])
		const connection = yield* makeSupervisor({ whileConnected: Domain.mount([lamp('session')]) })
		yield* connection.replace(Option.some({ key: 'test', open: Effect.succeed({ listen: Effect.never }) }))
	})
	const { instance } = start(t, make, BaseConfig, send)
	await instance.init({}, true)
	await settle()
	assert.deepEqual(strategies, ['used', 'used'])
})
