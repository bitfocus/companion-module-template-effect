import assert from 'node:assert/strict'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test, type TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { InstanceStatus } from '@companion-module/base'
import { Effect, Schema } from 'effect'
import { startModule, until } from '../../../test/harness.ts'
import ModuleInstance from '../src/entrypoint.ts'
import { Incoming, Outgoing } from '../src/hub/protocol.ts'
import { fakeHub } from './fake-hub.ts'

async function connect(t: TestContext, settings: object = {}) {
	const hub = await fakeHub(t)
	const module = startModule(t, { Instance: ModuleInstance })
	const config = { host: '127.0.0.1', port: hub.port, ...settings }
	await module.instance.init(config, true)
	await until(() => module.values.output_1_input === 'Camera 1' && module.values.serial_1_route === 'Deck 2')
	hub.received.length = 0
	const warned = (text: string) => module.logs.some((line) => line.startsWith('warn') && line.includes(text))
	return { ...module, hub, config, warned }
}
const unlocked = { ignore_lock: false }

// What the bmd-videohub module offers, so a button made for one fits the other.
const actions = {
	rename_destination: ['destination', 'label'],
	rename_source: ['source', 'label'],
	rename_serial: ['serial', 'label'],
	route: ['source', 'destination', 'ignore_lock'],
	route_routed: ['source_routed_to_destination', 'destination', 'ignore_lock'],
	route_to_previous: ['destination', 'ignore_lock'],
	route_serial: ['source', 'destination', 'ignore_lock'],
	select_destination: ['destination'],
	select_destination_step: ['offset', 'wrap'],
	route_source: ['source', 'ignore_lock'],
	route_source_step: ['destination', 'offset', 'wrap', 'ignore_lock'],
	take: ['ignore_lock'],
	clear: [],
	load_route_from_file: ['source_file'],
	store_route_in_file: ['destination_file'],
	lock_output: ['output', 'lock_state', 'ignore_lock'],
	lock_serial: ['serial', 'lock_state', 'ignore_lock'],
}
const feedbacks = {
	input_bg: ['input', 'output'],
	serial_bg: ['input', 'output'],
	selected_destination: ['output'],
	selected_source: ['input'],
	take: [],
	take_tally_source: ['input'],
	take_tally_dest: ['output'],
	lock_output: ['output'],
	lock_serial: ['serial'],
}

await test('it has the same actions, feedbacks, options and variables as bmd-videohub', async (t) => {
	const { options, values } = await connect(t)
	assert.deepEqual(options('actions'), actions)
	assert.deepEqual(options('feedbacks'), feedbacks)
	const shown = ['output_1', 'output_1_input', 'output_1_input_id', 'output_1_lock_state', 'input_1']
	const serial = ['serial_1', 'serial_1_route', 'serial_1_lock_state']
	const selected = ['destination', 'source', 'queued_source'].flatMap((name) => [
		`selected_${name}`,
		`selected_${name}_id`,
	])
	for (const id of [...shown, ...serial, ...selected]) {
		assert.ok(id in values, id)
	}
})

await test('blocks are read and written the way the hub does', async () => {
	const read = Schema.decodeEffect(Incoming)
	const write = Schema.encodeEffect(Outgoing)
	const program = Effect.gen(function* () {
		assert.deepEqual(yield* read('SERIAL PORT ROUTING:\n0 5\n1 -1'), {
			title: 'SERIAL PORT ROUTING',
			body: [
				{ port: 1, value: 6 },
				{ port: 2, value: 0 },
			],
		})
		assert.deepEqual(yield* read('INPUT LABELS:\n0 Camera: left 1\n1 \n2'), {
			title: 'INPUT LABELS',
			body: [
				{ port: 1, value: 'Camera: left 1' },
				{ port: 2, value: '' },
				{ port: 3, value: '' },
			],
		})
		assert.deepEqual(yield* read('ACK'), { title: 'ACK', body: [] })
		assert.deepEqual(yield* read('ALARM STATUS:\n0 ok'), { title: 'ALARM STATUS', body: ['0 ok'] })
		assert.ok(yield* Effect.isFailure(read('VIDEO OUTPUT ROUTING:\n0 x')))
		const body = [
			{ port: 1, value: 6 },
			{ port: 2, value: 1 },
		]
		assert.equal(yield* write({ title: 'VIDEO OUTPUT ROUTING', body }), 'VIDEO OUTPUT ROUTING:\n0 5\n1 0')
		assert.equal(yield* write({ title: 'PING', body: [] }), 'PING:')
	})
	await Effect.runPromise(program)
})

await test('a route goes to the hub, and buttons follow what the hub reports', async (t) => {
	const { hub, press, button, checks, values, statuses, logs } = await connect(t)
	assert.equal(statuses.at(-1)?.[0], InstanceStatus.Ok)
	const first = button('input_bg', 'first', { output: 1, input: 1 })
	const replay = button('input_bg', 'replay', { output: 1, input: 4 })
	const preview = button('input_bg', 'preview', { output: 2, input: 2 })
	const monitor = button('input_bg', 'monitor', { output: 3, input: 4 })
	const read = () => Promise.all([first, replay, preview, monitor].map((each) => each.read()))
	assert.deepEqual(await read(), [true, false, true, true])
	assert.equal(values.output_3, 'Multiview')
	assert.equal(values.output_3_input, 'Replay')

	// An expression can return the number as text.
	await press('route', { destination: '1', source: '4', ...unlocked })
	await until(() => checks.length === 2)
	assert.deepEqual(hub.received.splice(0), ['VIDEO OUTPUT ROUTING:\n0 3'])
	assert.deepEqual(checks.splice(0).toSorted(), ['first', 'replay'])
	assert.deepEqual(await read(), [false, true, true, true])
	assert.equal(values.output_1_input_id, 4)

	await press('route', { destination: 3, source: 1, ...unlocked })
	await until(() => values.output_3_input === 'Camera 1')
	assert.deepEqual(hub.received.splice(0), ['VIDEO MONITORING OUTPUT ROUTING:\n0 0'])
	await press('route_routed', { destination: 3, source_routed_to_destination: 2, ...unlocked })
	await until(() => values.output_3_input === 'Camera 2')

	// Somebody uses the front panel.
	hub.change('VIDEO OUTPUT ROUTING', [0, 1])
	await until(() => values.output_1_input === 'Camera 2')
	assert.deepEqual(
		logs.filter((line) => line.startsWith('warn')),
		[],
	)
})

await test('going back follows the history of a destination, step by step', async (t) => {
	const { hub, press, values, warned } = await connect(t)
	const back = () => press('route_to_previous', { destination: 1, ...unlocked })
	for (const [source, label] of [
		[1, 'Camera 2'],
		[3, 'Replay'],
		[1, 'Camera 2'],
	] as const) {
		hub.change('VIDEO OUTPUT ROUTING', [0, source])
		await until(() => values.output_1_input === label)
	}
	for (const label of ['Replay', 'Camera 2', 'Camera 1']) {
		await back()
		await until(() => values.output_1_input === label)
	}
	hub.received.length = 0
	await back()
	assert.ok(warned('no previous route'))
	assert.equal(hub.received.length, 0)
	// A step that fails can be tried again.
	hub.change('VIDEO OUTPUT ROUTING', [0, 3])
	await until(() => values.output_1_input === 'Replay')
	hub.change('VIDEO OUTPUT LOCKS', [0, 'O'])
	await until(() => values.output_1_lock_state === 'Owned')
	await back()
	assert.ok(warned('Destination 1 is locked'))
	hub.change('VIDEO OUTPUT LOCKS', [0, 'U'])
	await until(() => values.output_1_lock_state === 'Unlocked')
	await back()
	await until(() => values.output_1_input === 'Camera 1')
})

await test('locks can be toggled, set by an expression and forced, and stop a route', async (t) => {
	const { hub, press, button, checks, values, warned } = await connect(t)
	const locked = button('lock_output', 'locked', { output: 1 })
	const lock = (lock_state: string | number, ignore_lock = false, output = 1) =>
		press('lock_output', { output, lock_state, ignore_lock })
	assert.equal(await locked.read(), false)
	await lock('T')
	await until(() => checks.length === 1)
	assert.equal(await locked.read(), true)
	assert.equal(values.output_1_lock_state, 'Owned')
	hub.received.length = 0
	await press('route', { destination: 1, source: 2, ...unlocked })
	assert.ok(warned('Destination 1 is locked'))
	assert.equal(hub.received.length, 0)
	await press('route', { destination: 1, source: 2, ignore_lock: true })
	await until(() => values.output_1_input === 'Camera 2')

	hub.received.length = 0
	for (const state of ['unlock', 'Locked', -1, 5, ' u ', 0]) {
		const before = hub.received.length
		await lock(state)
		await until(() => hub.received.length === before + 1)
		await until(() => values.output_1_lock_state === (hub.received.at(-1)?.endsWith('O') ? 'Owned' : 'Unlocked'))
	}
	assert.deepEqual(
		hub.received.splice(0).map((block) => block.slice(-1)),
		['U', 'O', 'U', 'O', 'U', 'O'],
	)
	await lock('sometimes')
	assert.ok(warned('"sometimes" is not a lock state'))

	hub.change('VIDEO OUTPUT LOCKS', [0, 'L'])
	await until(() => values.output_1_lock_state === 'Locked')
	hub.received.length = 0
	await lock('U', true)
	assert.deepEqual(hub.received.splice(0), ['VIDEO OUTPUT LOCKS:\n0 F', 'VIDEO OUTPUT LOCKS:\n0 U'])
	await lock('O', false, 3)
	assert.deepEqual(hub.received, ['MONITORING OUTPUT LOCKS:\n0 O'])
	await until(() => values.output_3_lock_state === 'Owned')
	hub.mood.confused = true
	await press('route', { destination: 2, source: 1, ...unlocked })
	assert.ok(warned('did not understand'))
})

await test('a panel selects a destination and a source, and an encoder steps through both', async (t) => {
	const { hub, press, button, values, warned } = await connect(t)
	await press('route_source', { source: 2, ...unlocked })
	assert.ok(warned('Select a destination first'))
	const program = button('selected_destination', 'program', { output: 1 })
	const replay = button('selected_source', 'replay', { input: 4 })
	assert.deepEqual([await program.read(), await replay.read()], [false, false])

	await press('select_destination', { destination: 1 })
	assert.deepEqual([values.selected_destination, values.selected_destination_id], ['Program', 1])
	assert.deepEqual([values.selected_source, values.selected_source_id], ['Camera 1', 1])
	await press('route_source', { source: 4, ...unlocked })
	await until(() => values.selected_source === 'Replay')
	await until(() => hub.received.length === 1)
	assert.deepEqual([await program.read(), await replay.read()], [true, true])

	const turn = (offset: number, wrap: boolean) => press('select_destination_step', { offset, wrap })
	await turn(-1, true)
	assert.equal(values.selected_destination, 'Multiview')
	await turn(5, false)
	assert.equal(values.selected_destination, 'Multiview')
	await turn(1, true)
	assert.equal(values.selected_destination, 'Program')

	// Input 3 is an empty slot, so the step before 4 is 2.
	const source = (offset: number, destination: number | 'selected' = 'selected') =>
		press('route_source_step', { destination, offset, wrap: true, ...unlocked })
	await source(-1)
	await until(() => values.selected_source === 'Camera 2')
	await source(1, 2)
	await until(() => values.output_2_input === 'Replay')
	await source(1, 2)
	await until(() => values.output_2_input === 'Camera 1')
})

await test('with TAKE, a route waits until somebody takes or clears it', async (t) => {
	const { hub, press, button, values } = await connect(t, { take: true })
	const ready = button('take', 'ready', {})
	const camera = button('take_tally_source', 'camera', { input: 2 })
	const program = button('take_tally_dest', 'program', { output: 1 })
	const preview = button('take_tally_dest', 'preview', { output: 2 })
	const lit = async () => {
		// A feedback follows right after the action that changed it.
		await wait(20)
		return Promise.all([ready, camera, program, preview].map((each) => each.read()))
	}
	assert.deepEqual(await lit(), [false, false, false, false])
	await press('select_destination', { destination: 1 })
	await press('route_source', { source: 2, ...unlocked })
	assert.deepEqual([values.selected_queued_source, values.selected_queued_source_id], ['Camera 2', 2])
	assert.deepEqual(await lit(), [true, true, true, false])
	await press('select_destination', { destination: 2 })
	assert.deepEqual(await lit(), [true, true, false, true])
	assert.equal(hub.received.length, 0)

	// Turning further continues from what waits, not from what is on air.
	await press('route_source_step', { destination: 'selected', offset: 1, wrap: true, ...unlocked })
	assert.equal(values.selected_queued_source, 'Replay')
	await press('clear')
	assert.deepEqual(await lit(), [false, false, false, false])
	assert.equal(values.selected_destination, 'Preview')
	await press('take', unlocked)
	assert.equal(hub.received.length, 0)

	await press('route_source', { source: 1, ...unlocked })
	await press('take', unlocked)
	assert.deepEqual(hub.received, ['VIDEO OUTPUT ROUTING:\n1 0'])
	assert.equal(values.selected_queued_source, '?')
	await until(() => values.selected_source === 'Camera 1')
})

await test('encoder presets step through destinations and sources, and take by pressing', async (t) => {
	const { hub, preset, values } = await connect(t, { take: true })
	const destination = preset('encoder_select_destination')
	const source = preset('encoder_route_source')
	assert.ok(destination.isEncoder && source.isEncoder && !preset('take').isEncoder)
	await destination.rotateRight()
	assert.equal(values.selected_destination, 'Preview')
	await destination.rotateLeft()
	assert.equal(values.selected_destination, 'Program')
	await source.rotateRight()
	await source.rotateRight()
	assert.equal(values.selected_queued_source, 'Replay')
	const lights = async (id: string) => {
		const states = preset(id).lights.map((light) => light.read())
		return Promise.all(states)
	}
	assert.deepEqual(await lights('select_destination_1'), [true, true])
	assert.deepEqual(await lights('route_source_4'), [false, true])
	assert.equal(hub.received.length, 0)
	await source.down()
	await until(() => values.selected_source === 'Replay')
	assert.deepEqual(hub.received, ['VIDEO OUTPUT ROUTING:\n0 3'])
})

await test('a momentary preset shows a source only while it is pressed', async (t) => {
	const { preset, groups, values } = await connect(t)
	const replay = preset('route_momentary_1_4')
	await replay.down()
	await until(() => values.output_1_input === 'Replay')
	await replay.up()
	await until(() => values.output_1_input === 'Camera 1')
	const routing = groups('Routing')
	assert.deepEqual(Object.keys(routing), [
		'To 1: Program',
		'To 1: Program, while pressed',
		'To 2: Preview',
		'To 2: Preview, while pressed',
		'To 3: Multiview',
		'To 3: Multiview, while pressed',
	])
	assert.deepEqual(routing['To 1: Program'], ['route_1_1', 'route_1_2', 'route_1_4'])
	assert.deepEqual(groups('Selection')['Rotary encoders'], ['encoder_select_destination', 'encoder_route_source'])
	await preset('route_serial_2_1').down()
	await until(() => values.serial_2_route === 'Deck 1')
})

await test('serial ports are routed, locked and renamed like the others', async (t) => {
	const { hub, press, button, values, warned } = await connect(t)
	const routed = button('serial_bg', 'routed', { input: 1, output: 2 })
	const locked = button('lock_serial', 'locked', { serial: 2 })
	assert.deepEqual([await routed.read(), await locked.read()], [false, false])
	assert.equal(values.serial_2_route, '?')
	await press('route_serial', { source: 1, destination: 2, ...unlocked })
	await until(() => values.serial_2_route === 'Deck 1')
	assert.equal(await routed.read(), true)
	await press('lock_serial', { serial: 2, lock_state: 'O', ignore_lock: false })
	await until(() => values.serial_2_lock_state === 'Owned')
	assert.equal(await locked.read(), true)
	await press('route_serial', { source: 2, destination: 2, ...unlocked })
	assert.ok(warned('Destination 2 is locked'))
	await press('rename_serial', { serial: 1, label: 'VTR' })
	await until(() => values.serial_1 === 'VTR' && values.serial_2_route === 'VTR')
	assert.deepEqual(hub.received, [
		'SERIAL PORT ROUTING:\n1 0',
		'SERIAL PORT LOCKS:\n1 O',
		'SERIAL PORT LABELS:\n0 VTR',
	])
})

await test('routes are saved in a file and brought back, also for monitoring outputs', async (t) => {
	const { hub, press, values, warned } = await connect(t)
	const folder = await mkdtemp(join(tmpdir(), 'videohub-'))
	t.after(() => rm(folder, { recursive: true }))
	const file = join(folder, 'routes.txt')
	hub.change('VIDEO OUTPUT ROUTING', [0, 1])
	await until(() => values.output_1_input === 'Camera 2')
	await press('store_route_in_file', { destination_file: file })
	const text = await readFile(file, 'utf8')
	assert.equal(text.split(':')[0].trim(), '0 1,1 1,2 3')
	assert.match(text, /Routing history: \n0 0,1\n1 1\n2 3\n$/)

	hub.change('VIDEO OUTPUT ROUTING', [0, 0], [1, 3])
	hub.change('VIDEO MONITORING OUTPUT ROUTING', [0, 0])
	hub.received.length = 0
	await press('load_route_from_file', { source_file: file })
	assert.deepEqual(hub.received.splice(0), [
		'VIDEO OUTPUT ROUTING:\n0 1\n1 1',
		'VIDEO MONITORING OUTPUT ROUTING:\n0 3',
	])
	await until(() => values.output_3_input === 'Replay')

	await writeFile(file, '0 0,1 99 : one of these does not exist')
	await press('load_route_from_file', { source_file: file })
	assert.ok(warned('"1 99"'))
	await press('load_route_from_file', { source_file: join(folder, 'missing.txt') })
	assert.ok(warned('Could not read the file'))
	assert.equal(hub.received.length, 0)
})

await test('labels reach the buttons and the choices, and are remembered while the hub is offline', async (t) => {
	const { hub, press, values, saved, config, choices } = await connect(t)
	assert.deepEqual(choices('route', 'source'), ['1: Camera 1', '2: Camera 2', '4: Replay'])
	await press('rename_source', { source: 1, label: 'Jib' })
	await press('rename_destination', { destination: 3, label: 'Wall' })
	await until(() => values.input_1 === 'Jib' && values.output_3 === 'Wall')
	assert.deepEqual(hub.received, ['INPUT LABELS:\n0 Jib', 'MONITORING OUTPUT LABELS:\n0 Wall'])
	await until(() => values.output_1_input === 'Jib')
	await until(() => choices('route', 'destination')?.at(2) === '3: Wall')

	const stored = Schema.decodeUnknownSync(Schema.Record(Schema.String, Schema.Json))(saved.at(-1))
	assert.deepEqual([stored.inputCount, stored.monitoringCount, stored.serialCount], [4, 1, 2])
	const later = startModule(t, { Instance: ModuleInstance })
	hub.close()
	await later.instance.init({ ...config, ...stored }, false)
	await until(() => later.values.input_1 === 'Jib')
	assert.deepEqual(later.choices('route', 'source'), ['1: Jib', '2: Camera 2', '4: Replay'])
	// Routes can have changed since, so they are not shown until the hub is back.
	assert.equal(later.values.output_1_input, '?')
	await later.press('route', { destination: 1, source: 1, ...unlocked })
	assert.ok(later.logs.some((line) => line.includes('The device is disconnected')))
})

await test('labels stay while a hub takes its time to report them', async (t) => {
	const { hub, saved, config } = await connect(t)
	const stored = Schema.decodeUnknownSync(Schema.Record(Schema.String, Schema.Json))(saved.at(-1))
	hub.mood.slow = true
	const later = startModule(t, { Instance: ModuleInstance })
	await later.instance.init({ ...config, ...stored }, false)
	await until(() => later.values.output_1_input === 'Camera 1')
	await wait(50)
	// Nothing has changed, so nothing is saved, and least of all ports without their names.
	assert.deepEqual(later.saved, [])
})

await test('buttons can be prepared before there is a hub', async (t) => {
	const { instance, values, choices, options } = startModule(t, { Instance: ModuleInstance })
	await instance.init({ host: '', outputCount: 2, monitoringCount: 1 }, true)
	await until(() => values.output_3 === 'Monitor 1')
	assert.equal(choices('route', 'source')?.length, 12)
	assert.deepEqual(choices('route', 'destination'), ['1: Output 1', '2: Output 2', '3: Monitor 1'])
	assert.ok(!('route_serial' in options('actions')))
})

await test('nothing is claimed about the routes while the hub is away', async (t) => {
	const { hub, button, checks, values } = await connect(t)
	const routed = button('input_bg', 'routed', { output: 1, input: 1 })
	assert.equal(await routed.read(), true)
	hub.drop()
	await until(() => checks.length === 1)
	assert.equal(await routed.read(), false)
	await until(() => checks.length === 2, 500)
	assert.equal(await routed.read(), true)
	await until(() => values.output_1_input === 'Camera 1')
})
