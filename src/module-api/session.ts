import {
	Cause,
	type Context,
	Duration,
	Effect,
	FiberHandle,
	Option,
	Schedule,
	type Scope,
	Semaphore,
	Stream,
} from 'effect'
import { ConnectionError } from './connection-error.ts'
import type { TransportServices } from './connection.ts'
import { type DomainServices, type Mountable, type NeedsOf, mount } from './domain.ts'
import type { DomainRegistry, Dynamic } from './domain-registry.ts'
import { Status } from './module-api.ts'
import { ModuleContext } from './module-context.ts'
import { ModuleStatus, type StatusTracker } from './module-status.ts'
import type { InvalidSettings } from './settings.ts'

type ModuleServices = DomainServices | DomainRegistry | TransportServices

// One way to connect with the current settings. Opening includes the login. Listening ends when the connection does.
export interface Attempt<Value, R = never> {
	// A live session is kept as long as this stays equal.
	readonly identity: unknown
	readonly open: Effect.Effect<
		{
			readonly session: Value
			readonly listen: Effect.Effect<void, ConnectionError>
			// Fails as soon as the connection is gone, even before anybody listens.
			readonly lost?: Effect.Effect<never, ConnectionError>
		},
		ConnectionError,
		TransportServices | R
	>
	readonly openTimeout?: Duration.Duration
}

const retry = Schedule.min([Schedule.exponential(Duration.millis(500)), Schedule.spaced(Duration.seconds(24))]).pipe(
	Schedule.jittered,
	Schedule.setInputType<ConnectionError>(),
	Schedule.while(({ input }) => input.kind === 'transient'),
)

// A stream with a buffer, a merge or a debounce listens in a fiber of its own, which starts one round later.
// Each of these can be inside another. Counting rounds instead of time also works on a busy machine.
const everybodyListens = Effect.yieldNow.pipe(Effect.repeat({ times: 10 }), Effect.asVoid)

type OnOpen<Value, R> = (session: Value) => Effect.Effect<void, ConnectionError, R | Scope.Scope>

// Each attempt owns its socket. Release it before sleeping or opening the next one.
export const superviseAttempt = Effect.fn('Session.attempt')(function* <Value, H = never, R = never>(
	{ open, openTimeout = Duration.seconds(10) }: Attempt<Value, H>,
	status: StatusTracker,
	onOpen?: OnOpen<Value, R>,
	startWarning = Duration.seconds(5),
) {
	const attempt = Effect.gen(function* () {
		yield* Effect.logDebug('Opening connection')
		yield* status.set(Status.Connecting)
		const {
			session,
			listen,
			lost = Effect.never,
		} = yield* open.pipe(
			Effect.timeoutOrElse({
				duration: openTimeout,
				orElse: () => new ConnectionError({ kind: 'transient', message: 'Connection timed out' }),
			}),
		)
		if (onOpen) {
			// Messages wait until every domain has started, so none of them misses the first one.
			const reminder = Effect.logWarning('A domain is still starting, so messages have to wait.').pipe(
				Effect.delay(startWarning),
				Effect.andThen(Effect.never),
			)
			yield* onOpen(session).pipe(
				Effect.andThen(everybodyListens),
				Effect.raceFirst(lost),
				Effect.raceFirst(reminder),
			)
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

export const makeSupervisor = Effect.fn('Session.supervisor')(function* <Value, H = never, R = never>(
	onOpen?: OnOpen<Value, R>,
	startWarning?: Duration.Duration,
) {
	const status = yield* ModuleStatus.track
	const handle = yield* FiberHandle.make()
	const dependencies = yield* Effect.context<ModuleStatus | TransportServices | H | Exclude<R, Scope.Scope>>()
	let active = Option.none<unknown>()
	const interrupt = FiberHandle.clear(handle).pipe(
		Effect.tap(() =>
			Effect.sync(() => {
				active = Option.none()
			}),
		),
	)
	const stop = Effect.andThen(interrupt, status.clear)
	// A live session is kept while it leads to the same place. Asking again restarts one that has given up.
	const replace = Effect.fn('Session.replace')(function* (next: Option.Option<Attempt<Value, H>>) {
		const reuse =
			Option.isSome(next) &&
			Option.contains(active, next.value.identity) &&
			Option.isSome(yield* FiberHandle.get(handle))
		if (!reuse) {
			yield* interrupt
		}
		if (Option.isNone(next)) {
			yield* status.set(Status.Ok)
		} else if (!reuse) {
			active = Option.some(next.value.identity)
			// Report before the supervisor starts, so the module never looks ready in between.
			yield* status.set(Status.Connecting)
			const run = superviseAttempt(next.value, status, onOpen, startWarning)
			yield* FiberHandle.run(handle, run.pipe(Effect.provideContext(dependencies)))
		}
	})
	const leadsTo = (identity: unknown) => Option.contains(active, identity)
	return { stop, replace, leadsTo }
})

// What a session class knows: how to connect, how to log in and what the messages look like.
interface SessionClass<S, Value, C, L> {
	readonly tag: Context.Key<S, Value>
	readonly attempt: Effect.Effect<Option.Option<Attempt<Value, L>>, InvalidSettings, C>
}

const supervise = Effect.fn('Session.supervise')(function* <S, Value, C, L, R>(
	session: SessionClass<S, Value, C, L>,
	domains: readonly Mountable<R>[],
) {
	const module = yield* ModuleContext
	const services = yield* Effect.context<C>()
	const supervisor = yield* makeSupervisor<Value, L, Exclude<R | DomainServices | DomainRegistry, S>>((live) =>
		mount(domains).pipe(Effect.provideService(session.tag, live)),
	)
	const turns = yield* Semaphore.make(1)
	// Reads the settings again each time, because the module may have saved newer ones in the meantime.
	const attempt = Effect.flatMap(module.isConfigured, (configured) =>
		configured ? session.attempt.pipe(Effect.provideContext(services), Effect.option) : Effect.succeedNone,
	)
	// A save from the settings form always counts, since repeating it retries a failed login.
	const configure = attempt.pipe(
		Effect.flatMap(Option.match({ onNone: () => supervisor.stop, onSome: supervisor.replace })),
		Semaphore.withPermit(turns),
	)
	yield* module.onConfigure(() => configure)
	yield* configure
	// The module can also change its own settings. Only a new destination matters then.
	const follow = attempt.pipe(
		Effect.flatMap((next) =>
			Option.isNone(next) || Option.exists(next.value, ({ identity }) => supervisor.leadsTo(identity))
				? Effect.void
				: supervisor.replace(next.value),
		),
		Semaphore.withPermit(turns),
	)
	yield* module.updated.pipe(
		Stream.runForEach(() => follow),
		Effect.forkScoped({ startImmediately: true }),
	)
})

/**
 * Keeps a remote connected while the settings allow it. The domains start with each session, with the session
 * as a service, and close with it. It is mounted like a domain, and adds no controls of its own.
 */
export function whileConnected<S, Value, C, L, D extends readonly Mountable<unknown>[] = readonly []>(
	session: SessionClass<S, Value, C, L>,
	domains?: D,
): Effect.Effect<Dynamic<never>, never, ModuleServices | C | L | Exclude<NeedsOf<D[number]>, S>>
export function whileConnected<S, Value, C, L, R>(
	session: SessionClass<S, Value, C, L>,
	domains: readonly Mountable<R>[] = [],
): Effect.Effect<Dynamic<never>, never, ModuleServices | C | L | Exclude<R, S>> {
	return Effect.as(supervise(session, domains), { changes: Stream.empty })
}
