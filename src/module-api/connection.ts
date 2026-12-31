import {
	Deferred,
	Duration,
	Effect,
	FiberHandle,
	Match,
	Option,
	Ref,
	Schedule,
	Schema,
	type Scope,
	Semaphore,
} from 'effect'
import { Socket } from 'effect/socket'
import type { Settings } from './settings.ts'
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

const openWebSocket = Effect.fn('WebSocket.open')(function* <A>(
	url: string,
	schema: Schema.Codec<A, unknown>,
	onMessage: (value: A) => Effect.Effect<void, { readonly message: string }>,
) {
	const api = yield* ModuleApi
	const parse = api.json.parse(schema)
	const receive = (message: string) =>
		parse(message).pipe(
			Effect.flatMap(onMessage),
			Effect.catch(() => Effect.logWarning('Ignored an invalid WebSocket message.')),
		)
	const socket = yield* Socket.makeWebSocket(url, { openTimeout: Duration.seconds(8) })
	const read = yield* Socket.readerString(socket).pipe(Effect.mapError(socketError))
	const writer = yield* socket.writer
	return {
		listen: read.pipe(
			Effect.flatMap((batch) => Effect.forEach(batch, receive, { discard: true })),
			Effect.forever,
			Effect.mapError(socketError),
		),
		write: (message: string) => writer.write(message).pipe(Effect.mapError(socketError)),
	}
})

export function webSocket<A>(
	url: string,
	schema: Schema.Codec<A, unknown>,
	onMessage: (value: A) => Effect.Effect<void, { readonly message: string }>,
): Session {
	return { key: url, open: openWebSocket(url, schema, onMessage) }
}

// One client per supervisor. A command belongs to the session in which it started.
export const webSocketClient = Effect.fn('WebSocket.client')(function* <Input, Output>(options: {
	readonly incoming: Schema.Codec<Input, unknown>
	readonly outgoing: Schema.Codec<Output, unknown>
	readonly receive: (event: Input, url: string) => Effect.Effect<void, { readonly message: string }>
}) {
	const api = yield* ModuleApi
	const encode = api.json.stringify(options.outgoing)
	const offline = new ConnectionError({ kind: 'transient', message: 'The device is disconnected.' })
	type Send = (command: Output) => Effect.Effect<void, ConnectionError | Schema.SchemaError>
	const active = yield* Ref.make(Option.none<Send>())
	const session = (url: string): Session => ({
		key: url,
		open: Effect.gen(function* () {
			const { listen, write } = yield* openWebSocket(url, options.incoming, (event) =>
				options.receive(event, url),
			)
			const closed = yield* Deferred.make<never, ConnectionError>()
			const writes = yield* Semaphore.make(1)
			const send: Send = (command) =>
				encode(command).pipe(
					Effect.flatMap(write),
					Semaphore.withPermit(writes),
					Effect.raceFirst(Deferred.await(closed)),
				)
			yield* Effect.acquireRelease(Ref.set(active, Option.some(send)), () =>
				Ref.update(
					active,
					Option.filter((current) => current !== send),
				).pipe(Effect.andThen(Deferred.fail(closed, offline))),
			)
			return { listen }
		}),
	})
	const send = Effect.fn('WebSocket.send')(function* (command: Output) {
		const current = yield* Ref.get(active)
		if (Option.isNone(current)) {
			return yield* offline
		}
		yield* current.value(command)
	})
	return { session, send }
})

const retry = Schedule.min([Schedule.exponential(Duration.millis(500)), Schedule.spaced(Duration.seconds(24))]).pipe(
	Schedule.jittered,
	Schedule.setInputType<ConnectionError>(),
	Schedule.while(({ input }) => input.kind === 'transient'),
)

// Each attempt owns its socket. Release it before sleeping or opening the next one.
export const supervise = Effect.fn('Connection.supervise')(function* <R = never>(
	session: Session,
	source = Symbol('connection'),
	whileConnected?: Effect.Effect<void, ConnectionError, R | Scope.Scope>,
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
			yield* whileConnected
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
	readonly whileConnected?: Effect.Effect<void, ConnectionError, R | Scope.Scope>
}) {
	const source = Symbol('connection')
	const status = yield* ModuleStatus
	yield* Effect.addFinalizer(() => status.clear(source))
	const handle = yield* FiberHandle.make()
	const dependencies = yield* Effect.context<
		ModuleApi | ModuleStatus | Socket.WebSocketConstructor | Exclude<R, Scope.Scope>
	>()
	let active = Option.none<string>()
	const interrupt = FiberHandle.clear(handle).pipe(
		Effect.tap(() =>
			Effect.sync(() => {
				active = Option.none()
			}),
		),
	)
	const stop = Effect.andThen(interrupt, status.clear(source))
	const replace = Effect.fn('Connection.replace')(function* (
		next: Option.Option<Session>,
		configure: Effect.Effect<void> = Effect.void,
	) {
		const key = Option.map(next, (session) => session.key)
		const reuse =
			Option.isSome(key) && Option.contains(active, key.value) && Option.isSome(yield* FiberHandle.get(handle))
		if (!reuse) {
			yield* interrupt
		}
		yield* configure
		if (Option.isNone(next)) {
			yield* status.set(source, Status.Ok)
		} else if (!reuse) {
			active = key
			const run = supervise(next.value, source, options?.whileConnected)
			yield* FiberHandle.run(handle, run.pipe(Effect.provideContext(dependencies)))
		}
	})
	return { stop, replace }
})

const mount = Effect.fn('Connection.mount')(function* <C, R = never>(
	settings: Settings<C>,
	options: {
		readonly session: (config: C) => Option.Option<Session>
		readonly whileConnected?: Effect.Effect<void, ConnectionError, R | Scope.Scope>
	},
) {
	const supervisor = yield* make(options)
	const configure = (config: C) => supervisor.replace(options.session(config))
	yield* settings.onConfigure(Option.match({ onNone: () => supervisor.stop, onSome: configure }))
	const current = yield* settings.get
	if (Option.isSome(current)) {
		yield* configure(current.value)
	}
})

export const Connection = { make, mount }
