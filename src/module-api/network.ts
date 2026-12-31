import {
	TCPHelper,
	TelnetHelper,
	type TCPHelperOptions,
	type UDPHelperOptions,
	type UDPHelperEvents,
	InstanceStatus,
} from '@companion-module/base'
// oxlint-disable-next-line effecttsgo/node-builtin-import -- The SDK applies TTL before bind and can leak the socket on failure.
import { createSocket } from 'node:dgram'
import { Cause, Data, Duration, Effect, Queue, Schema, Stream } from 'effect'

export class NetworkError extends Schema.TaggedError<NetworkError, { readonly brand: unique symbol }>()(
	'NetworkError',
	{
		operation: Schema.Literals(['open', 'connect', 'send', 'receive', 'close']),
		cause: Schema.Defect(),
	},
) {}

export type NetworkEvent = Data.TaggedEnum<{
	Connected: {}
	Ended: {}
	Drain: {}
	Listening: {}
	Data: { bytes: Uint8Array }
	Datagram: { bytes: Uint8Array; source: UDPHelperEvents['data'][1] }
	Status: { status: InstanceStatus; message?: string }
	Error: { error: NetworkError }
	Command: { command: string; option: number }
	Subnegotiation: { bytes: Uint8Array }
}>
export const NetworkEvent = Data.taggedEnum<NetworkEvent>()

type ClientOptions = Omit<TCPHelperOptions, 'reconnect_interval'> & { reconnectInterval?: Duration.Duration }
type Message = string | Uint8Array
const payload = (value: Message) => (typeof value === 'string' ? value : Buffer.from(value))
const attempt = <A>(operation: NetworkError['operation'], run: () => A) =>
	Effect.try({ try: run, catch: (cause) => new NetworkError({ operation, cause }) })
const write = <A>(run: () => Promise<A>) =>
	Effect.tryPromise({ try: run, catch: (cause) => new NetworkError({ operation: 'send', cause }) })

const eventBuffer = Effect.gen(function* () {
	const queue = yield* Queue.make<NetworkEvent, NetworkError>({ capacity: 1024, strategy: 'dropping' })
	const emit = (event: NetworkEvent) => {
		if (!Queue.offerUnsafe(queue, event)) {
			Queue.failCauseUnsafe(
				queue,
				Cause.fail(new NetworkError({ operation: 'receive', cause: 'Network event buffer full' })),
			)
		}
	}
	yield* Effect.addFinalizer(() => Queue.shutdown(queue))
	return { emit, events: Stream.fromQueue(queue) }
})

// The SDK starts connecting on the next turn. Preserve errors as events across reconnects.
const open = Effect.fn('Network.open')(function* <C extends TCPHelper | TelnetHelper>(
	create: () => C,
	listen: (client: C, emit: (event: NetworkEvent) => void) => void,
) {
	const { events, emit } = yield* eventBuffer
	const client = yield* Effect.acquireRelease(attempt('open', create), (client) =>
		attempt('close', () => {
			if (!client.isDestroyed) {
				client.destroy()
			}
		}).pipe(Effect.catch((error) => Effect.logWarning('Socket cleanup failed', error))),
	)
	listen(client, emit)
	return { client, events, isDestroyed: Effect.sync(() => client.isDestroyed) }
})

const client = Effect.fn('Network.client')(function* (
	protocol: 'tcp' | 'telnet',
	host: string,
	port: number,
	options: ClientOptions = {},
) {
	if (!Number.isInteger(port) || port < 1 || port > 65535) {
		return yield* new NetworkError({ operation: 'open', cause: 'Port must be between 1 and 65535' })
	}
	const { reconnectInterval, ...rest } = options
	const settings = reconnectInterval ? { ...rest, reconnect_interval: Duration.toMillis(reconnectInterval) } : rest
	const { client, events, isDestroyed } = yield* open(
		() => (protocol === 'tcp' ? new TCPHelper(host, port, settings) : new TelnetHelper(host, port, settings)),
		(socket, emit) => {
			socket.on('error', (cause) =>
				emit(NetworkEvent.Error({ error: new NetworkError({ operation: 'receive', cause }) })),
			)
			socket.on('data', (bytes) => emit(NetworkEvent.Data({ bytes })))
			socket.on('status_change', (status: InstanceStatus, message: string | undefined) =>
				emit(NetworkEvent.Status({ status, message })),
			)
			socket.on('connect', () => emit(NetworkEvent.Connected()))
			socket.on('end', () => emit(NetworkEvent.Ended()))
			socket.on('drain', () => emit(NetworkEvent.Drain()))
			if (socket instanceof TelnetHelper) {
				socket.on('iac', (command, option) => emit(NetworkEvent.Command({ command, option })))
				socket.on('sb', (bytes) => emit(NetworkEvent.Subnegotiation({ bytes })))
			}
		},
	)
	return {
		events,
		isDestroyed,
		isConnected: Effect.sync(() => client.isConnected),
		isConnecting: Effect.sync(() => client.isConnecting),
		connect: attempt('connect', () => !client.isConnected && !client.isConnecting && client.connect()),
		send: (message: Message) => attempt('send', () => client.send(payload(message))),
		sendAsync: (message: Message) => write(() => client.sendAsync(payload(message))),
	}
})

export const Network = {
	tcp: (host: string, port: number, options?: ClientOptions) => client('tcp', host, port, options),
	telnet: (host: string, port: number, options?: ClientOptions) => client('telnet', host, port, options),
	udp: Effect.fn('Network.udp')(function* (host: string, port: number, options: UDPHelperOptions = {}) {
		const { emit, events } = yield* eventBuffer
		let closed = false
		const socket = yield* Effect.acquireRelease(
			attempt('open', () => createSocket('udp4')),
			(socket) =>
				Effect.callback<void>((resume) => {
					closed = true
					try {
						socket.close(() => resume(Effect.void))
					} catch {
						// A failed bind may already have released the underlying handle.
						resume(Effect.void)
					}
				}),
		)
		const onError = (cause: Error) => {
			emit(NetworkEvent.Status({ status: InstanceStatus.UnknownError, message: cause.message }))
			emit(NetworkEvent.Error({ error: new NetworkError({ operation: 'receive', cause }) }))
		}
		socket.on('message', (bytes, source) => emit(NetworkEvent.Datagram({ bytes, source })))
		yield* Effect.callback<void, NetworkError>((resume) => {
			const fail = (cause: unknown) => resume(new NetworkError({ operation: 'open', cause }))
			socket.once('error', fail)
			try {
				socket.bind(options.bind_port ?? 0, options.bind_ip, () => {
					socket.off('error', fail)
					socket.on('error', onError)
					resume(Effect.void)
				})
			} catch (cause) {
				fail(cause)
			}
		})
		yield* attempt('open', () => {
			if (options.broadcast !== undefined) {
				socket.setBroadcast(options.broadcast)
			}
			if (options.ttl !== undefined) {
				socket.setTTL(options.ttl)
			}
			if (options.multicast_ttl !== undefined) {
				socket.setMulticastTTL(options.multicast_ttl)
			}
			if (options.multicast_interface !== undefined) {
				socket.setMulticastInterface(options.multicast_interface)
			}
		})
		emit(NetworkEvent.Status({ status: InstanceStatus.Ok }))
		emit(NetworkEvent.Listening())
		const send = (message: Message, done: (error: Error | null) => void) =>
			socket.send(payload(message), port, host, done)
		return {
			events,
			isDestroyed: Effect.sync(() => closed),
			send: (message: Message) =>
				attempt('send', () =>
					send(message, (error) => {
						if (error) {
							onError(error)
						}
					}),
				),
			sendAsync: (message: Message) =>
				Effect.callback<void, NetworkError>((resume) => {
					const fail = (cause: unknown) => resume(new NetworkError({ operation: 'send', cause }))
					try {
						send(message, (error) => (error ? fail(error) : resume(Effect.void)))
					} catch (cause) {
						fail(cause)
					}
				}),
		}
	}),
}
