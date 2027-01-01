import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer, type Socket } from 'node:net'
import type { TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { WebSocketServer, type WebSocket } from 'ws'
import type ModuleInstance from '../src/entrypoint.ts'

type Instance = Pick<
	InstanceType<typeof ModuleInstance>,
	'init' | 'configUpdated' | 'destroy' | 'getConfigFields' | 'handleStartStopRecordActions' | 'log'
>
type Feedbacks = Record<
	string,
	{
		callback: (event: object, context: object) => Promise<unknown>
		unsubscribe: (event: object, context: object) => unknown
		options: readonly Option[]
	}
>
type Step = 'down' | 'up' | 'rotate_left' | 'rotate_right'
interface Preset {
	readonly steps: readonly Partial<Record<Step, readonly { actionId: string; options: object }[]>>[]
	readonly feedbacks: readonly { feedbackId: string; options: object }[]
}
type Presets = Record<string, Preset>
interface Section {
	readonly name: string
	readonly definitions: readonly { name: string; presets: readonly string[] }[]
}
type Option = { id: string; choices?: readonly { label: string }[] }
type Actions = Record<
	string,
	{ callback: (event: object, context: object) => Promise<unknown>; options: readonly Option[] }
>

// Runs a module the way Companion does, and records everything it tells the host.
export function startModule(t: TestContext, { Instance }: { Instance: new (internal: unknown) => Instance }) {
	const statuses: unknown[][] = []
	const logs: string[] = []
	const saved: unknown[] = []
	const values: Record<string, unknown> = {}
	const actions: Actions = {}
	const feedbacks: Feedbacks = {}
	const checks: string[] = []
	const sections: Section[] = []
	let presets: Presets = {}
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		saveConfig: (config: unknown) => saved.push(config),
		setActionDefinitions: (next: Actions) => Object.assign(actions, next),
		setFeedbackDefinitions: (next: Feedbacks) => Object.assign(feedbacks, next),
		checkFeedbacks() {},
		checkFeedbacksById: (ids: string[]) => checks.push(...ids),
		setVariableDefinitions() {},
		setVariableValues: (next: object) => Object.assign(values, next),
		setPresetDefinitions: (next: readonly Section[], definitions: Presets) => {
			sections.splice(0, Infinity, ...next)
			presets = definitions
		},
		updateStatus: (...report: unknown[]) => statuses.push(report),
	})
	t.after(() => instance.destroy())
	t.mock.method(instance, 'log', (level: string, message: string) => {
		if (level !== 'debug') {
			logs.push(level + ' ' + message)
		}
	})
	const press = (id: string, options: object = {}) =>
		actions[id].callback({ actionId: id, options, id: 'a', controlId: 'b' }, {})
	// A button made from a preset. Each call does what Companion does for that gesture.
	const preset = (id: string) => {
		const { steps, feedbacks } = presets[id]
		const run = (step: Step) => async () => {
			for (const { actionId, options } of steps[0][step] ?? []) {
				await press(actionId, options)
			}
		}
		return {
			down: run('down'),
			up: run('up'),
			rotateLeft: run('rotate_left'),
			rotateRight: run('rotate_right'),
			isEncoder: 'rotate_left' in steps[0] || 'rotate_right' in steps[0],
			lights: feedbacks.map(({ feedbackId, options }) => button(feedbackId, `${id} ${feedbackId}`, options)),
		}
	}
	// The preset IDs in each group of a section.
	const groups = (section: string) =>
		Object.fromEntries(
			(sections.find(({ name }) => name === section)?.definitions ?? []).map(({ name, presets }) => [
				name,
				presets,
			]),
		)
	// The option IDs of every action or feedback.
	const options = (kind: 'actions' | 'feedbacks') =>
		Object.fromEntries(
			Object.entries(kind === 'actions' ? actions : feedbacks).map(([id, control]) => [
				id,
				control.options.map((option) => option.id),
			]),
		)
	// The labels in a dropdown of an action.
	const choices = (id: string, field: string) =>
		actions[id].options.find((option) => option.id === field)?.choices?.map(({ label }) => label)
	// A button with one feedback. `read` is what Companion does when it is told to check.
	const button = (feedbackId: string, id: string, options: object) => {
		const event = { feedbackId, id, controlId: id, options, previousOptions: null }
		return {
			read: () => feedbacks[feedbackId].callback(event, {}),
			remove: () => feedbacks[feedbackId].unsubscribe(event, {}),
		}
	}
	return { instance, statuses, logs, saved, values, checks, press, button, preset, groups, choices, options }
}

export async function until(check: () => boolean, attempts = 300) {
	for (let attempt = 0; attempt < attempts && !check(); attempt++) {
		await wait(10)
	}
	assert.ok(check(), 'Timed out')
}

export async function webSocketServer(t: TestContext, onConnection: (socket: WebSocket) => void) {
	const server = new WebSocketServer({ port: 0, host: '127.0.0.1' })
	let connections = 0
	server.on('connection', (socket) => {
		connections++
		onConnection(socket)
	})
	await once(server, 'listening')
	t.after(() => {
		for (const client of server.clients) {
			client.terminate()
		}
		server.close()
	})
	const address = server.address()
	assert.ok(address && typeof address === 'object')
	return { port: address.port, connections: () => connections }
}

export async function tcpServer(t: TestContext, onConnection: (socket: Socket) => void) {
	const sockets: Socket[] = []
	const server = createServer((socket) => {
		sockets.push(socket)
		socket.on('error', () => {})
		onConnection(socket)
	})
	server.listen(0, '127.0.0.1')
	await once(server, 'listening')
	t.after(() => {
		for (const socket of sockets) {
			socket.destroy()
		}
		server.close()
	})
	const address = server.address()
	assert.ok(address && typeof address === 'object')
	const close = () => {
		server.close()
		for (const socket of sockets) {
			socket.destroy()
		}
	}
	return { port: address.port, sockets, close }
}
