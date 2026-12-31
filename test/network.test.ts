import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer } from 'node:net'
import { createSocket } from 'node:dgram'
import { test } from 'node:test'
import { Duration, Effect, Stream } from 'effect'
import { Network, NetworkEvent } from '../src/module-api/index.ts'

for (const protocol of ['tcp', 'telnet'] as const) {
	await test(`${protocol} delivers events, writes and closes with its scope`, async (t) => {
		const server = createServer((peer) => {
			peer.on('error', () => peer.destroy())
			peer.on('data', (data) => {
				if (protocol === 'telnet') {
					peer.write(Buffer.from([255, 251, 1, 255, 250, 42, 255, 240]))
				}
				peer.write(data)
			})
		})
		t.after(() => {
			server.close()
		})
		server.listen(0, '127.0.0.1')
		await once(server, 'listening')
		const address = server.address()
		assert.ok(address && typeof address !== 'string')
		const program = Effect.gen(function* () {
			const socket = yield* Network[protocol]('127.0.0.1', address.port, { reconnect: false })
			let command = false
			let subnegotiation = false
			let received = ''
			yield* socket.events.pipe(
				Stream.runForEachWhile((event) =>
					Effect.gen(function* () {
						if (NetworkEvent.$is('Error')(event)) {
							return yield* event.error
						}
						if (NetworkEvent.$is('Connected')(event)) {
							assert.ok(yield* socket.isConnected)
							assert.equal(yield* socket.isConnecting, false)
							assert.equal(yield* socket.connect, false)
							assert.ok(yield* Effect.isFailure(socket.send('')))
							assert.ok(yield* socket.sendAsync('ping'))
						}
						if (NetworkEvent.$is('Command')(event)) {
							command = event.option === 1
						}
						if (NetworkEvent.$is('Subnegotiation')(event)) {
							subnegotiation = event.bytes.includes(42)
						}
						if (NetworkEvent.$is('Data')(event)) {
							received += new TextDecoder().decode(event.bytes)
						}
						return received.length < 4
					}),
				),
			)
			assert.equal(received, 'ping')
			assert.equal(command, protocol === 'telnet')
			assert.equal(subnegotiation, protocol === 'telnet')
			return { closed: socket.isDestroyed }
		})
		const { closed } = await Effect.runPromise(program.pipe(Effect.scoped, Effect.timeout(Duration.seconds(4))))
		assert.equal(await Effect.runPromise(closed), true)
	})
}

await test('dedicated UDP sends a datagram and receives the peer address', async (t) => {
	const server = createSocket('udp4')
	t.after(() => server.close())
	server.on('message', (packet, peer) => server.send(packet, peer.port, peer.address))
	server.bind(0, '127.0.0.1')
	await once(server, 'listening')
	const program = Effect.gen(function* () {
		const socket = yield* Network.udp('127.0.0.1', server.address().port, {
			bind_ip: '127.0.0.1',
			// oxlint-disable-next-line module/prefer-duration -- IP hop limit.
			ttl: 32,
			// oxlint-disable-next-line module/prefer-duration -- Multicast hop limit.
			multicast_ttl: 1,
			broadcast: false,
		})
		yield* Stream.runForEachWhile(socket.events, (event) =>
			Effect.gen(function* () {
				if (NetworkEvent.$is('Error')(event)) {
					return yield* event.error
				}
				if (NetworkEvent.$is('Listening')(event)) {
					yield* socket.sendAsync(new Uint8Array([1, 2, 3]))
				}
				if (NetworkEvent.$is('Datagram')(event)) {
					assert.equal(event.source.port, server.address().port)
					assert.deepEqual([...event.bytes], [1, 2, 3])
					return false
				}
				return true
			}),
		)
		return { closed: socket.isDestroyed }
	})
	const { closed } = await Effect.runPromise(program.pipe(Effect.scoped, Effect.timeout(Duration.seconds(4))))
	assert.equal(await Effect.runPromise(closed), true)
})

await test('invalid client settings fail in the error channel and release the UDP bind', async (t) => {
	const probe = createSocket('udp4')
	probe.bind(0, '127.0.0.1')
	await once(probe, 'listening')
	const port = probe.address().port
	probe.close()
	await once(probe, 'close')
	const program = Effect.gen(function* () {
		assert.ok(yield* Effect.isFailure(Network.tcp('127.0.0.1', -1)))
		assert.ok(
			yield* Effect.isFailure(
				Network.udp('127.0.0.1', port, { bind_ip: '127.0.0.1', bind_port: port, ttl: -1 }).pipe(Effect.scoped),
			),
		)
	})
	await Effect.runPromise(program.pipe(Effect.scoped, Effect.timeout(Duration.seconds(4))))
	const next = createSocket('udp4')
	t.after(() => next.close())
	next.bind(port, '127.0.0.1')
	await once(next, 'listening')
})
