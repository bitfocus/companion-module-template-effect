import { WebSocket } from 'ws'
import {
	Cause,
	Context,
	Deferred,
	Duration,
	Effect,
	Equal,
	FiberHandle,
	Layer,
	Match,
	Option,
	Predicate,
	Schedule,
	type Schema,
	type Scope,
	Semaphore,
	Stream,
} from 'effect'
import { Socket } from 'effect/socket'
import type { Selection } from './settings.ts'
import { ModuleStatus, type StatusTracker } from './module-status.ts'
import { ModuleApi, Status } from './module-api.ts'
import type { HandshakeSession, RpcClient } from './rpc.ts'
import { ConnectionError, describeCause } from './connection-error.ts'
import { tcpTransport } from './tcp.ts'

type Services = Scope.Scope | ModuleApi | ModuleStatus | Socket.WebSocketConstructor

// One attempt to connect. Opening includes any login. Listening ends when the connection does.
export interface Session {
	readonly key: string
	readonly open: Effect.Effect<
		{
			readonly listen: Effect.Effect<void, ConnectionError>
			// Fails as soon as the connection is gone, even before anybody listens.
			readonly lost?: Effect.Effect<never, ConnectionError>
		},
		ConnectionError,
		Services
	>
	// Defaults to 10 seconds.
	readonly openTimeout?: Duration.Duration
}

// Text in, text out. A transport knows nothing about the messages it carries.
export interface Transport {
	readonly key: string
	readonly open: Effect.Effect<
		{
			readonly listen: (receive: (message: string) => Effect.Effect<void>) => Effect.Effect<void, ConnectionError>
			readonly write: (message: string) => Effect.Effect<void, ConnectionError>
		},
		ConnectionError,
		Services
	>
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

// Available inside whileConnected. Requiring it keeps a domain from being mounted anywhere else.
export class CurrentConnection extends Context.Service<CurrentConnection, { readonly key: string }>()(
	'companion/CurrentConnection',
) {}

type WhileConnected<R> = Effect.Effect<void, ConnectionError, R | Scope.Scope | CurrentConnection>

const retry = Schedule.min([Schedule.exponential(Duration.millis(500)), Schedule.spaced(Duration.seconds(24))]).pipe(
	Schedule.jittered,
	Schedule.setInputType<ConnectionError>(),
	Schedule.while(({ input }) => input.kind === 'transient'),
)

// Each attempt owns its socket. Release it before sleeping or opening the next one.
export const supervise = Effect.fn('Connection.supervise')(function* <R = never>(
	session: Session,
	status: StatusTracker,
	whileConnected?: WhileConnected<R>,
	setupWarning = Duration.seconds(5),
) {
	const attempt = Effect.gen(function* () {
		yield* Effect.logDebug('Opening connection')
		yield* status.set(Status.Connecting)
		const { listen, lost = Effect.never } = yield* session.open.pipe(
			Effect.timeoutOrElse({
				duration: session.openTimeout ?? Duration.seconds(10),
				orElse: () => new ConnectionError({ kind: 'transient', message: 'Connection timed out' }),
			}),
		)
		if (whileConnected) {
			// The fiber stays until the session closes, so child fibers started in whileConnected do too.
			const ready = yield* Deferred.make<void, ConnectionError>()
			yield* whileConnected.pipe(
				Effect.provideService(CurrentConnection, { key: session.key }),
				Effect.andThen(Deferred.succeed(ready, undefined)),
				Effect.andThen(Effect.never),
				Effect.catchCause((cause) => Deferred.failCause(ready, cause)),
				Effect.forkScoped({ startImmediately: true }),
			)
			const reminder = Effect.logWarning(
				'whileConnected is still running. Messages wait until it returns, so use Effect.forkScoped for long-running work.',
			).pipe(Effect.delay(setupWarning), Effect.andThen(Effect.never))
			yield* Deferred.await(ready).pipe(Effect.raceFirst(lost), Effect.raceFirst(reminder))
		}
		yield* status.set(Status.Ok)
		yield* Effect.logInfo('Connected')
		const [elapsed, failure] = yield* listen.pipe(
			Effect.match({
				onSuccess: () => new ConnectionError({ kind: 'transient', message: 'Connection closed' }),
				onFailure: (error) => error,
			}),
			Effect.timed,
		)
		// A stable session earns one immediate reconnect and a fresh retry schedule.
		if (failure.kind === 'transient' && Duration.isGreaterThanOrEqualTo(elapsed, Duration.seconds(30))) {
			yield* Effect.logWarning('Disconnected, reconnecting')
			yield* status.set(Status.Disconnected, failure.message)
			return
		}
		return yield* failure
	}).pipe(
		Effect.tapError((error) =>
			error.kind === 'transient'
				? Effect.logWarning('Connection lost, retrying').pipe(Effect.annotateLogs({ reason: error.message }))
				: Effect.void,
		),
		Effect.tapError((error) =>
			status.set(
				error.kind === 'authentication'
					? Status.AuthenticationFailure
					: error.kind === 'configuration'
						? Status.BadConfig
						: Status.ConnectionFailure,
				error.message,
			),
		),
		// Report the failure before closing the session, so its cleared statuses never look healthy.
		Effect.scoped,
	)
	yield* attempt.pipe(
		Effect.retry(retry),
		Effect.forever,
		Effect.catch((error) => Effect.logError(error.message)),
		Effect.tapCause((cause) =>
			Cause.hasDies(cause)
				? Effect.logError('The connection stopped because of a bug in the module.', cause).pipe(
						Effect.andThen(status.set(Status.ConnectionFailure, 'Unexpected module error. See the log.')),
					)
				: Effect.void,
		),
	)
})

export const makeSupervisor = Effect.fn('Connection.supervisor')(function* <R = never>(options?: {
	readonly whileConnected?: WhileConnected<R>
	readonly setupWarning?: Duration.Duration
}) {
	const status = yield* ModuleStatus.track
	const handle = yield* FiberHandle.make()
	const dependencies = yield* Effect.context<
		ModuleApi | ModuleStatus | Socket.WebSocketConstructor | Exclude<Exclude<R, CurrentConnection>, Scope.Scope>
	>()
	let active = Option.none<unknown>()
	const interrupt = FiberHandle.clear(handle).pipe(
		Effect.tap(() =>
			Effect.sync(() => {
				active = Option.none()
			}),
		),
	)
	const stop = Effect.andThen(interrupt, status.clear)
	// A live session is kept while its identity stays equal. The address is the default identity.
	const replace = Effect.fn('Connection.replace')(function* (
		next: Option.Option<Session>,
		identity: unknown = Option.getOrUndefined(next)?.key,
	) {
		const reuse =
			Option.isSome(next) && Option.contains(active, identity) && Option.isSome(yield* FiberHandle.get(handle))
		if (!reuse) {
			yield* interrupt
		}
		if (Option.isNone(next)) {
			yield* status.set(Status.Ok)
		} else if (!reuse) {
			active = Option.some(identity)
			// Report before the supervisor starts, so the module never looks ready in between.
			yield* status.set(Status.Connecting)
			const run = supervise(next.value, status, options?.whileConnected, options?.setupWarning)
			yield* FiberHandle.run(handle, run.pipe(Effect.provideContext(dependencies)))
		}
	})
	return { stop, replace }
})

// Reconnects when the selected settings change. Select everything the session depends on.
const mount = Effect.fn('Connection.mount')(function* <A, R = never>(
	settings: Selection<A>,
	options: {
		readonly session: (selected: A) => Option.Option<Session>
		readonly whileConnected?: WhileConnected<R>
		readonly setupWarning?: Duration.Duration
	},
) {
	const supervisor = yield* makeSupervisor(options)
	const turns = yield* Semaphore.make(1)
	let applied = Option.none<A>()
	const configure = Effect.fn('Connection.configure')(function* (selected: Option.Option<A>) {
		applied = selected
		yield* Option.match(selected, {
			onNone: () => supervisor.stop,
			onSome: (value) => supervisor.replace(options.session(value), value),
		})
	})
	// A save from the settings form always counts, since repeating it retries a failed login.
	// Read the settings again here, because the module may have saved newer ones in the meantime.
	const reconfigure = Effect.flatMap(settings.get, configure).pipe(Semaphore.withPermit(turns))
	yield* settings.onConfigure(() => reconfigure)
	yield* reconfigure
	// The module can also change its own settings.
	const follow = Effect.gen(function* () {
		const latest = yield* settings.get
		if (Option.isSome(latest) && !Equal.equals(latest, applied)) {
			yield* configure(latest)
		}
	}).pipe(Semaphore.withPermit(turns))
	yield* settings.updated.pipe(
		Stream.runForEach(() => follow),
		Effect.forkScoped({ startImmediately: true }),
	)
})

interface ConnectOptions<Target, Input, Output, H, R, D, C> {
	// The device service, such as Device.
	readonly client: Effect.Effect<RpcClient<Input, Output>, never, D>
	// Select everything the connection depends on, including credentials. None means stay offline.
	readonly connectTo: Effect.Effect<Selection<Option.Option<Target>>, never, C>
	// Log in here. The device stays offline to everybody else until this succeeds.
	readonly handshake?: (
		session: HandshakeSession<Input, Output>,
		target: Target,
	) => Effect.Effect<unknown, ConnectionError | Schema.SchemaError, H>
	// How long the login may take. Raise it when somebody has to confirm on the device. Defaults to 10 seconds.
	readonly handshakeTimeout?: Duration.Duration
	// Runs before the first message is delivered, so it must return. Use Effect.forkScoped for the rest.
	readonly whileConnected?: WhileConnected<R>
	// When to warn that whileConnected has not returned. Defaults to 5 seconds.
	readonly setupWarning?: Duration.Duration
}

// Inside Effect.all, TypeScript would infer an unused parameter as any and hide missing services.
// NoInfer would prevent that too, but then nothing could provide them.
type Needs<R> = [R][R extends unknown ? 0 : never]
type Connect<Base> = <Target extends Base, Input, Output, H = never, R = never, D = never, C = never>(
	options: ConnectOptions<Target, Input, Output, H, R, D, C>,
) => Effect.Effect<void, never, Services | Needs<H | D | C | Exclude<Exclude<R, CurrentConnection>, Scope.Scope>>>

const connector = <Base>(name: string, transport: (target: Base) => Transport): Connect<Base> =>
	Effect.fn(name)(function* <Target extends Base, Input, Output, H, R, D, C>({
		client,
		connectTo,
		handshake,
		handshakeTimeout,
		...options
	}: ConnectOptions<Target, Input, Output, H, R, D, C>) {
		const device = yield* client
		const services = yield* Effect.context<H>()
		yield* mount(yield* connectTo, {
			session: Option.map((target) =>
				device.session(transport(target), {
					handshake:
						handshake && ((session) => handshake(session, target).pipe(Effect.provideContext(services))),
					handshakeTimeout,
				}),
			),
			...options,
		})
	})

export const Connection = {
	mount,
	webSocket: connector('Connection.webSocket', (target: string | WebSocketTarget) => webSocketTransport(target)),
	tcp: connector('Connection.tcp', tcpTransport),
}
