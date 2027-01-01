import type { Socket } from 'node:net'
import type { TestContext } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { tcpServer } from '../../../test/harness.ts'

// Behaves like a small Videohub, with one empty input slot, a monitoring output and two serial ports. It
// acknowledges what it understands, also when a lock stops it.
export async function fakeHub(t: TestContext) {
	const tables: Record<string, (string | number)[]> = {
		'INPUT LABELS': ['Camera 1', 'Camera 2', 'Empty', 'Replay'],
		'OUTPUT LABELS': ['Program', 'Preview'],
		'MONITORING OUTPUT LABELS': ['Multiview'],
		'SERIAL PORT LABELS': ['Deck 1', 'Deck 2'],
		'VIDEO OUTPUT ROUTING': [0, 1],
		'VIDEO MONITORING OUTPUT ROUTING': [3],
		'SERIAL PORT ROUTING': [1, -1],
		'VIDEO OUTPUT LOCKS': ['U', 'U'],
		'MONITORING OUTPUT LOCKS': ['U'],
		'SERIAL PORT LOCKS': ['U', 'U'],
		'VIDEO INPUT STATUS': ['BNC', 'Optical', 'None', 'BNC'],
		'VIDEO OUTPUT STATUS': ['BNC', 'BNC', 'BNC'],
		'SERIAL PORT STATUS': ['RS422', 'RS422'],
	}
	const received: string[] = []
	const mood = { confused: false, slow: false }
	const clients = new Set<Socket>()
	const write = (title: string, rows: readonly (readonly [number, string | number])[]) =>
		`${title}:\n${rows.map(([index, value]) => `${index} ${value}\n`).join('')}\n`
	// A change from the front panel or from another client.
	const change = (title: string, ...rows: (readonly [number, string | number])[]) => {
		for (const [index, value] of rows) {
			tables[title][index] = value
		}
		for (const client of clients) {
			client.write(write(title, rows))
		}
	}

	const { port, close } = await tcpServer(t, (socket) => {
		clients.add(socket)
		socket.on('close', () => clients.delete(socket))
		const introduction =
			'PROTOCOL PREAMBLE:\nVersion: 2.8\n\n' +
			'VIDEOHUB DEVICE:\nDevice present: true\nModel name: Fake Videohub\nVideo inputs: 4\nVideo outputs: 2\n' +
			'Video monitoring outputs: 1\nSerial ports: 2\n\n'
		const report =
			Object.entries(tables)
				.map(([title, values]) =>
					write(
						title,
						values.map((value, index) => [index, value]),
					),
				)
				.join('') + 'SERIAL PORT DIRECTIONS:\n0 auto\n1 auto\n\nEND PRELUDE:\n\n'
		socket.write(mood.slow ? introduction : introduction + report)
		if (mood.slow) {
			void wait(100).then(() => socket.write(report))
		}
		let pending = ''
		socket.on('data', (data) => {
			const blocks = (pending + data.toString()).split('\n\n')
			pending = blocks.pop() ?? ''
			for (const block of blocks) {
				received.push(block)
				socket.write(mood.confused ? 'NAK\n\n' : 'ACK\n\n')
				const [title, body = ''] = block.split(':\n')
				if (mood.confused || !(title in tables)) {
					continue
				}
				const locks = tables[title.replace('VIDEO MONITORING', 'MONITORING').replace('ROUTING', 'LOCKS')]
				const rows = body.split('\n').map((line) => {
					const [index, value = ''] = line.split(/ (.*)/, 2)
					return [Number(index), value === 'F' ? 'U' : value] as const
				})
				// Only a lock of somebody else stops a route.
				const allowed = title.endsWith('ROUTING') ? rows.filter(([index]) => locks[index] !== 'L') : rows
				if (allowed.length) {
					change(title, ...allowed)
				}
			}
		})
	})
	const drop = () => {
		for (const client of clients) {
			client.destroy()
		}
	}
	return { port, mood, received, change, drop, close }
}
