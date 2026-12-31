import { Context, Duration, Effect, FiberHandle, Match, Option, Schedule, Schema, type Scope } from 'effect'
import { Socket } from 'effect/socket'
import type { Selection } from './settings.ts'
import { ModuleStatus } from './module-status.ts'
import { ModuleApi, Status } from './module-api.ts'

export class ConnectionError extends Schema.TaggedError<ConnectionError, { readonly brand: unique symbol }>()(
	'ConnectionError',
	{
		message: Schema.String,
		kind: Schema.Literals(['transient', 'authentication', 'configuration']),
	},
) {}

export type Session = {
	readonly key: string
	readonly open: Effect.Effect<
		{ readonly listen: Effect.Effect<void, ConnectionError> },
		ConnectionError,
		Scope.Scope | ModuleApi | ModuleStatus | Socket.WebSocketConstructor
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
	return new ConnectionError({ kind, message: error.message })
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
		Scope.Scope | Socket.WebSocketConstructor
	>
}

export const webSocketTransport = (url: string): Transport => ({
	key: url,
	open: Effect.gen(function* () {
		const socket = yield* Socket.makeWebSocket(url, { openTimeout: Duration.seconds(8) })
		const read = yield* Socket.readerString(socket).pipe(Effect.mapError(socketError))
		const writer = yield* socket.writer
		return {
			listen: (receive) =>
				read.pipe(
					Effect.flatMap((batch) => Effect.forEach(batch, receive, { discard: true })),
					Effect.forever,
					Effect.mapError(socketError),
				),
			write: (message) => writer.write(message).pipe(Effect.mapError(socketError)),
		}
	}),
})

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
	source = Symbol('connection'),
	whileConnected?: WhileConnected<R>,
) {
	const status = yield* ModuleStatus
	const attempt = Effect.gen(function* () {
		yield* Effect.logDebug('Opening connection')
		yield* status.set(source, Status.Connecting)
		const { listen } = yield* session.open.pipe(
			Effect.timeoutOrElse({
				duration: Duration.seconds(10),
				orElse: () => new ConnectionError({ kind: 'transient', message: 'Connection timed out' }),
			}),
		)
		if (whileConnected) {
			yield* whileConnected.pipe(Effect.provideService(CurrentConnection, { key: session.key }))
		}
		yield* status.set(source, Status.Ok)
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
			yield* status.set(source, Status.Disconnected, failure.message)
			return
		}
		return yield* failure
	}).pipe(
		Effect.scoped,
		Effect.tapError((error) =>
			error.kind === 'transient'
				? Effect.logWarning('Connection lost, retrying').pipe(Effect.annotateLogs({ reason: error.message }))
				: Effect.void,
		),
		Effect.tapError((error) =>
			status.set(
				source,
				error.kind === 'authentication'
					? Status.AuthenticationFailure
					: error.kind === 'configuration'
						? Status.BadConfig
						: Status.ConnectionFailure,
				error.message,
			),
		),
	)
	yield* attempt.pipe(
		Effect.retry(retry),
		Effect.forever,
		Effect.catch((error) => Effect.logError(error.message)),
		Effect.tapDefect(() => status.set(source, Status.ConnectionFailure, 'Unexpected connection error.')),
	)
})

const make = Effect.fn('Connection.make')(function* <R = never>(options?: {
	readonly whileConnected?: WhileConnected<R>
}) {
	const source = Symbol('connection')
	const status = yield* ModuleStatus
	yield* Effect.addFinalizer(() => status.clear(source))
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
	const stop = Effect.andThen(interrupt, status.clear(source))
	// A live session is kept while its identity stays equal. The address is the default identity.
	const replace = Effect.fn('Connection.replace')(function* (
		next: Option.Option<Session>,
		configure: Effect.Effect<void> = Effect.void,
		identity: unknown = Option.getOrUndefined(next)?.key,
	) {
		const reuse =
			Option.isSome(next) && Option.contains(active, identity) && Option.isSome(yield* FiberHandle.get(handle))
		if (!reuse) {
			yield* interrupt
		}
		yield* configure
		if (Option.isNone(next)) {
			yield* status.set(source, Status.Ok)
		} else if (!reuse) {
			active = Option.some(identity)
			const run = supervise(next.value, source, options?.whileConnected)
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
	},
) {
	const supervisor = yield* make(options)
	const configure = (selected: A) => supervisor.replace(options.session(selected), Effect.void, selected)
	yield* settings.onConfigure(Option.match({ onNone: () => supervisor.stop, onSome: configure }))
	const current = yield* settings.get
	if (Option.isSome(current)) {
		yield* configure(current.value)
	}
})

const webSocket = <R = never>(options: {
	readonly client: { readonly session: (transport: Transport) => Session }
	readonly url: Selection<Option.Option<string>>
	readonly whileConnected?: WhileConnected<R>
}) =>
	mount(options.url, {
		session: Option.map((url) => options.client.session(webSocketTransport(url))),
		whileConnected: options.whileConnected,
	})

export const Connection = { make, mount, webSocket }
