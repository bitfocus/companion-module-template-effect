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
type Actions = Record<string, { callback: (event: object, context: object) => Promise<unknown> }>

// Runs a module the way Companion does, and records everything it tells the host.
export function startModule(t: TestContext, { Instance }: { Instance: new (internal: unknown) => Instance }) {
	const statuses: unknown[][] = []
	const logs: string[] = []
	const saved: unknown[] = []
	const values: Record<string, unknown> = {}
	const actions: Actions = {}
	const instance = new Instance({
		_isInstanceContext: true,
		id: 'one',
		label: 'demo',
		saveConfig: (config: unknown) => saved.push(config),
		setActionDefinitions: (next: Actions) => Object.assign(actions, next),
		setFeedbackDefinitions() {},
		setVariableDefinitions() {},
		setVariableValues: (next: object) => Object.assign(values, next),
		setPresetDefinitions() {},
		updateStatus: (...report: unknown[]) => statuses.push(report),
	})
	t.after(() => instance.destroy())
	t.mock.method(instance, 'log', (level: string, message: string) => {
		if (level !== 'debug') {
			logs.push(level + ' ' + message)
		}
	})
	const press = (id: string) => actions[id].callback({ actionId: id, options: {}, id: 'a', controlId: 'b' }, {})
	return { instance, statuses, logs, saved, values, press }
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
	return { port: address.port, sockets }
}
