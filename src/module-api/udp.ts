import type { InstanceBase, SharedUdpSocketOptions, SharedUdpSocketMessageCallback } from '@companion-module/base'
import { Cause, Duration, Effect, Queue, Schema, Semaphore, Stream } from 'effect'

export class UdpError extends Schema.TaggedError<UdpError, { readonly brand: unique symbol }>()('UdpError', {
	cause: Schema.Defect(),
}) {}

type Datagram = Parameters<SharedUdpSocketMessageCallback>

export const sharedUdpSocket = (host: InstanceBase) =>
	Effect.fn('ModuleApi.createSharedUdpSocket')(function* (
		options: SharedUdpSocketOptions | 'udp4' | 'udp6',
		port: number,
	) {
		const incoming = yield* Queue.make<Datagram, UdpError>({ capacity: 256, strategy: 'dropping' })
		yield* Effect.addFinalizer(() => Queue.shutdown(incoming))
		const socket = host.createSharedUdpSocket(
			typeof options === 'string' ? { type: options } : options,
			(...packet) => {
				Queue.offerUnsafe(incoming, packet)
			},
		)
		const onError = (cause: Error) => {
			Queue.failCauseUnsafe(incoming, Cause.fail(new UdpError({ cause })))
		}
		socket.on('error', onError)

		// Shared sockets report errors via one event, without a request ID. Serialize sends.
		const lock = yield* Semaphore.make(1)
		const operation = (start: (done: () => void) => void) =>
			Effect.callback<void, UdpError>((resume) => {
				const fail = (cause: unknown) => {
					resume(new UdpError({ cause }))
				}
				socket.once('error', fail)
				try {
					start(() => {
						socket.off('error', fail)
						resume(Effect.void)
					})
				} catch (cause) {
					socket.off('error', fail)
					fail(cause)
				}
				return Effect.sync(() => {
					socket.off('error', fail)
				})
			})
		const close = operation((done) => socket.close(done)).pipe(Effect.timeout(Duration.seconds(5)), Effect.ignore)
		// The SDK cannot cancel a pending join. Release a late success even after interruption.
		let released = false
		let bound = false
		yield* Effect.addFinalizer(() => {
			released = true
			return bound ? close : Effect.void
		})
		yield* operation((done) =>
			socket.bind(port, undefined, () => {
				bound = true
				if (released) {
					socket.close()
				} else {
					done()
				}
			}),
		)
		return {
			messages: Stream.fromQueue(incoming),
			send: (data: string | Uint8Array, targetPort: number, address: string) =>
				operation((done) =>
					socket.send(typeof data === 'string' ? data : Buffer.from(data), targetPort, address, done),
				).pipe(Semaphore.withPermit(lock)),
		}
	})
