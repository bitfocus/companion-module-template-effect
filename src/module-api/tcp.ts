import { Cause, Deferred, Effect, Match, Queue, Stream } from 'effect'
import { Network, type NetworkError, type NetworkEvent } from './network.ts'
import type { Transport } from './connection.ts'
import { ConnectionError, describeCause } from './connection-error.ts'

export interface TcpTarget {
	readonly host: string
	readonly port: number
	// Ends each message in both directions. Defaults to a line feed, which also accepts CR LF.
	readonly delimiter?: string
}

const maxMessageLength = 1024 * 1024

const lost = (message: string) => new ConnectionError({ kind: 'transient', message })
const networkError = ({ operation, cause }: NetworkError) =>
	new ConnectionError({
		// Opening fails only for a port that cannot exist. The network reports its problems later.
		kind: operation === 'open' ? 'configuration' : 'transient',
		message: typeof cause === 'string' ? cause : (describeCause(cause) ?? 'The connection failed.'),
	})

// Collects chunks until a delimiter arrives. Characters and delimiters can be split across chunks.
export function messageSplitter(delimiter: string) {
	const decoder = new TextDecoder()
	let rest = ''
	return (bytes: Uint8Array) => {
		const parts = (rest + decoder.decode(bytes, { stream: true })).split(delimiter)
		rest = parts.pop() ?? ''
		const messages = delimiter === '\n' ? parts.map((part) => part.replace(/\r$/, '')) : parts
		return { messages: messages.filter((message) => message !== ''), pending: rest.length }
	}
}

export const tcpTransport = ({ host, port, delimiter = '\n' }: TcpTarget): Transport => ({
	key: `${host}:${port}`,
	target: { host, port, delimiter },
	open: Effect.gen(function* () {
		// The connection supervisor owns retries, so the SDK helper must not reconnect as well.
		const socket = yield* Network.tcp(host, port, { reconnect: false }).pipe(Effect.mapError(networkError))
		const connected = yield* Deferred.make<void, ConnectionError>()
		const incoming = yield* Effect.acquireRelease(Queue.bounded<string, ConnectionError>(256), Queue.shutdown)
		const split = messageSplitter(delimiter)
		const receive = Effect.fn('Tcp.receive')(function* (bytes: Uint8Array) {
			const { messages, pending } = split(bytes)
			yield* Effect.forEach(messages, (message) => Queue.offer(incoming, message), { discard: true })
			if (pending > maxMessageLength) {
				return yield* lost('The device sent a message without an end.')
			}
		})
		const handle = Match.type<NetworkEvent>().pipe(
			Match.tag('Connected', () => Effect.asVoid(Deferred.succeed(connected, undefined))),
			Match.tag('Data', ({ bytes }) => receive(bytes)),
			Match.tag('Error', ({ error }) => networkError(error)),
			Match.tag('Ended', () => lost('The device closed the connection.')),
			Match.orElse(() => Effect.void),
		)
		yield* socket.events.pipe(
			Stream.mapError(networkError),
			Stream.runForEach(handle),
			Effect.andThen(lost('The connection closed.')),
			Effect.catch((error) =>
				Deferred.fail(connected, error).pipe(Effect.andThen(Queue.failCause(incoming, Cause.fail(error)))),
			),
			Effect.forkScoped({ startImmediately: true }),
		)
		yield* Deferred.await(connected)
		return {
			listen: (deliver) => Queue.take(incoming).pipe(Effect.flatMap(deliver), Effect.forever),
			write: (message) =>
				socket.sendAsync(message + delimiter).pipe(
					Effect.mapError(networkError),
					Effect.flatMap((sent) => (sent ? Effect.void : lost('The device is disconnected.'))),
				),
		}
	}),
})
