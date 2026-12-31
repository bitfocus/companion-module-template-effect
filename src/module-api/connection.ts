import { WebSocket } from 'ws'
import { Duration, Effect, Layer, Match, Predicate, type Scope } from 'effect'
import { Socket } from 'effect/socket'
import { ConnectionError, describeCause } from './connection-error.ts'
import { tcpTransport } from './tcp.ts'

export type TransportServices = Scope.Scope | Socket.WebSocketConstructor

// Text in, text out. A transport knows nothing about the messages it carries.
export interface Transport {
	readonly key: string
	readonly open: Effect.Effect<
		{
			readonly listen: (receive: (message: string) => Effect.Effect<void>) => Effect.Effect<void, ConnectionError>
			readonly write: (message: string) => Effect.Effect<void, ConnectionError>
		},
		ConnectionError,
		TransportServices
	>
	// Two transports lead to the same place when these are equal. Defaults to the key.
	readonly target?: unknown
}

const socketError = (error: Socket.SocketError) => {
	const kind = Match.value(error.reason).pipe(
		Match.tag('SocketCloseError', ({ code }): ConnectionError['kind'] => {
			if (code === 1008 || code === 4401 || code === 4403) {
				return 'authentication'
			}
			return code === 1002 || code === 1003 ? 'configuration' : 'transient'
		}),
		Match.tag('SocketOpenError', ({ status }): ConnectionError['kind'] => {
			if (status === 401 || status === 403) {
				return 'authentication'
			}
			return status === 400 || status === 404 || status === 426 ? 'configuration' : 'transient'
		}),
		Match.orElse(() => 'transient' as const),
	)
	const { reason } = error
	const cause = 'cause' in reason ? describeCause(reason.cause) : undefined
	// Without a reason from the server, all there is to show is the close code.
	const message = /^\d+$/.test(error.message) ? `The connection closed (code ${error.message}).` : error.message
	return new ConnectionError({ kind, message: cause ?? message })
}

export interface WebSocketTarget {
	readonly url: string
	readonly headers?: Readonly<Record<string, string>>
	readonly protocols?: string[]
	// Many devices use a certificate they signed themselves. This accepts any certificate.
	readonly allowSelfSigned?: boolean
}

// Node's own WebSocket cannot ping, pause or report why a server refused it.
export const webSocketConstructor = Layer.succeed(Socket.WebSocketConstructor, (url, options) => {
	const { protocols, headers } =
		typeof options === 'string' || Array.isArray(options) ? { protocols: options } : (options ?? {})
	const socket = new WebSocket(url, protocols, {
		headers,
		rejectUnauthorized: !(Predicate.hasProperty(options, 'allowSelfSigned') && options.allowSelfSigned === true),
	})
	// A late error without a listener would end the module's process.
	socket.on('error', () => {})
	socket.on('unexpected-response', (_request, { statusCode }) => {
		socket.emit(
			'error',
			Object.assign(new Error(`The server answered with status ${statusCode}.`), { status: statusCode }),
		)
		socket.terminate()
	})
	return socket
})

const pingInterval = Duration.seconds(15)

// Finds connections that vanished without closing. Servers that never answer a ping are left alone.
const keepAlive = Effect.fn('WebSocket.keepAlive')(function* (socket: WebSocket, every: Duration.Duration) {
	let answers = 0
	const onPong = () => {
		answers++
	}
	yield* Effect.acquireRelease(
		Effect.sync(() => socket.on('pong', onPong).on('message', onPong)),
		() => Effect.sync(() => socket.off('pong', onPong).off('message', onPong)),
	)
	let answersPings = false
	while (true) {
		const before = answers
		yield* Effect.sync(() => socket.ping())
		yield* Effect.sleep(every)
		if (answers > before) {
			answersPings = true
		} else if (answersPings) {
			yield* Effect.sync(() => socket.terminate())
			return yield* new ConnectionError({ kind: 'transient', message: 'The device stopped responding.' })
		}
	}
}, Effect.scoped)

export const webSocketTransport = (target: string | WebSocketTarget, every = pingInterval): Transport => {
	const { url, ...options } = typeof target === 'string' ? { url: target } : target
	return {
		key: url,
		target,
		open: Effect.gen(function* () {
			const connect = yield* Socket.WebSocketConstructor
			const raw = yield* Effect.acquireRelease(
				Effect.try({
					try: () => connect(url, options),
					// The original error quotes the address, which can contain a token.
					catch: () =>
						new ConnectionError({
							kind: 'configuration',
							message: 'The WebSocket address or its headers are not valid.',
						}),
				}),
				(socket) => Effect.sync(() => socket.close(1000)),
			)
			const socket = yield* Socket.fromWebSocket(Effect.succeed(raw), { openTimeout: Duration.seconds(8) })
			const read = yield* Socket.readerString(socket).pipe(Effect.mapError(socketError))
			const writer = yield* socket.writer
			return {
				listen: (receive) => {
					const messages = read.pipe(
						Effect.flatMap((batch) => Effect.forEach(batch, receive, { discard: true })),
						Effect.forever,
						Effect.mapError(socketError),
					)
					return raw instanceof WebSocket ? Effect.raceFirst(messages, keepAlive(raw, every)) : messages
				},
				write: (message) => writer.write(message).pipe(Effect.mapError(socketError)),
			}
		}),
	}
}

/** Ways to reach a remote. Any object with the same shape works too. */
export const Transport = {
	webSocket: (target: string | WebSocketTarget) => webSocketTransport(target),
	tcp: tcpTransport,
}
