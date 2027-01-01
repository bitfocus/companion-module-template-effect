import {
	Cause,
	Context,
	Deferred,
	Duration,
	Effect,
	Exit,
	Fiber,
	Option,
	Queue,
	RcMap,
	Schema,
	type Scope,
	Semaphore,
	Stream,
	SubscriptionRef,
} from 'effect'
import { Json } from './json.ts'
import type { Transport } from './connection.ts'
import { ConnectionError } from './connection-error.ts'
import { ModuleContext } from './module-context.ts'
import type { Mountable } from './domain.ts'
import { type Attempt, whileConnected } from './session.ts'
import type { InvalidSettings } from './settings.ts'
import { makeSubscribers } from './subscribers.ts'

interface Heartbeat<Input, Output> {
	readonly every: Duration.Duration
	readonly command: Output
	// Name the reply when it looks like the one to a request, so the two are never mixed up.
	readonly reply?: Schema.Codec<Input, unknown>
}

interface Message {
	readonly message: string
}

// JSON is the default. A text protocol decodes and encodes each message as a string.
type Protocol<Input, Output, Login, C, L> = {
	/** Where to connect, usually from the settings. `Option.none()` means stay offline. */
	readonly connect: Effect.Effect<Transport | Option.Option<Transport>, InvalidSettings, C>
	/** Runs before the session starts. Its result is available as `login`. */
	readonly login?: (
		session: LoginSession<NoInfer<Input>, NoInfer<Output>>,
	) => Effect.Effect<Login, ConnectionError | Message, L>
	/** Raise it when somebody has to confirm on the remote. Defaults to 10 seconds. */
	readonly loginTimeout?: Duration.Duration
	/** What else the session depends on, such as a password. A change reconnects. */
	readonly dependsOn?: Effect.Effect<unknown, InvalidSettings, C>
	/** The connection counts as lost when nothing at all arrives between two of these. */
	readonly heartbeat?: Heartbeat<NoInfer<Input>, NoInfer<Output>>
} & (
	| {
			readonly format?: 'json'
			readonly incoming: Schema.Codec<Input, unknown>
			readonly outgoing: Schema.Codec<Output, unknown>
	  }
	| {
			readonly format: 'text'
			readonly incoming: Schema.Codec<Input, string>
			readonly outgoing: Schema.Codec<Output, string>
	  }
)

type SendError = ConnectionError | Schema.SchemaError

interface ReplyOptions<A> {
	readonly reply: Schema.Codec<A, unknown>
	// Pick the reply by its request ID. Requests without this run one at a time.
	readonly matching?: (reply: A) => boolean
	readonly timeout?: Duration.Duration
}

interface Commands<Input, Output> {
	// A command belongs to the session in which it started. It is never replayed.
	readonly send: (command: Output) => Effect.Effect<void, SendError>
	readonly request: <A extends Input>(command: Output, options: ReplyOptions<A>) => Effect.Effect<A, SendError>
}

interface Messages<Input> {
	// Follow one kind of message.
	readonly receive: <A extends Input>(schema: Schema.Codec<A, unknown>) => Stream.Stream<A>
}

// A login talks to the remote before anything else can. Messages that arrive meanwhile are kept,
// and delivered in order once the domains of the session have started.
export interface LoginSession<Input, Output> extends Commands<Input, Output> {
	// The oldest message of this kind that this login has not used yet, or the next one to arrive.
	readonly next: <A extends Input>(schema: Schema.Codec<A, unknown>) => Effect.Effect<A, ConnectionError>
}

/** One connection. Everything here belongs to it, and ends with it. */
export interface LiveSession<Input, Output, Login = void> extends Commands<Input, Output>, Messages<Input> {
	readonly address: string
	/** What the login returned. */
	readonly login: Login
}

/** How to follow one value on the remote. */
export interface RemoteValue<A, E> {
	/** Asks the remote to start reporting. */
	readonly subscribe?: Effect.Effect<unknown, E>
	/** Fetches the current value, after `subscribe`. */
	readonly initial?: Effect.Effect<NoInfer<A>, E>
	/** The messages that report a new value. */
	readonly updates: Schema.Codec<A, unknown>
	/** Picks the ones that are about this value. */
	readonly matching?: (update: A) => boolean
	/** Runs when nobody follows the value any more, unless the connection is already gone. */
	readonly unsubscribe?: Effect.Effect<unknown, E>
}

const replyTimeout = Duration.seconds(5)
const writeTimeout = Duration.seconds(10)
const connectTimeout = Duration.seconds(10)
const defaultLoginTimeout = Duration.seconds(10)
// A button that is rebuilt or edited comes back at once. Ending and starting could then overtake each other.
const subscriptionLinger = Duration.seconds(1)
const inboxCapacity = 4096
const maxReasons = 20
// Setup should finish long before this. It bounds memory when it does not.
const maxEarly = 100_000
// Lets a login act on a reply that arrived together with the close.
const lastWords = Duration.millis(100)

const lost = (message: string) => new ConnectionError({ kind: 'transient', message })
const offline = lost('The device is disconnected.')
const failAfter = (duration: Duration.Duration, message: string) =>
	Effect.timeoutOrElse({ duration, orElse: () => lost(message) })
const isConnectionError = Schema.is(ConnectionError)
// Retrying does not help when the module or its settings are wrong.
const asConnectionError = (error: ConnectionError | Message) =>
	isConnectionError(error) ? error : new ConnectionError({ kind: 'configuration', message: error.message })

// A request takes its reply, so a login does not see the same message again.
interface Arrival<Input> {
	readonly input: Input
	// Counts up in the order the remote sent them.
	readonly position: number
	// What is already known about its kind.
	readonly kinds: Map<object, boolean>
	used: boolean
}

// Where the reply to the latest request came in the stream of messages. Requests hear a reply before
// earlier messages have been delivered, so this tells which of those it replaces.
const LatestReply = Context.Reference<{ position: number } | undefined>('companion/LatestReply', {
	defaultValue: () => undefined,
})

function codec<Input, Output, Login, C, L>(protocol: Protocol<Input, Output, Login, C, L>) {
	return protocol.format === 'text'
		? {
				parse: Schema.decodeUnknownEffect(protocol.incoming),
				encode: Schema.encodeEffect(protocol.outgoing),
			}
		: { parse: Json.parse(protocol.incoming), encode: Json.stringify(protocol.outgoing) }
}

// Hundreds of buttons can wait for the same kind of message, so each message is checked only once per kind.
const isKind = <Input, A extends Input>(schema: Schema.Codec<A, unknown>) => {
	const accepts = Schema.is(schema)
	return (arrival: Arrival<Input>): arrival is Arrival<Input> & { readonly input: A } => {
		const accepted = arrival.kinds.get(schema) ?? accepts(arrival.input)
		arrival.kinds.set(schema, accepted)
		return accepted
	}
}

const receiveFrom =
	<Input>({ queue }: Arrivals<Input>): Messages<Input>['receive'] =>
	<A extends Input>(schema: Schema.Codec<A, unknown>) =>
		Stream.unwrap(Effect.map(queue(isKind<Input, A>(schema)), Stream.fromQueue)).pipe(
			Stream.map(({ input }) => input),
		)

type Arrivals<Input> = ReturnType<typeof makeSubscribers<Arrival<Input>>>
interface Live<Input, Output, Login> {
	readonly session: LiveSession<Input, Output, Login>
	readonly arrivals: Arrivals<Input>
	readonly ended: Effect.Effect<boolean>
	readonly scope: Scope.Scope
}
// What outlives a single session.
interface Hub<Input, Output, Login> {
	readonly current: SubscriptionRef.SubscriptionRef<Option.Option<Live<Input, Output, Login>>>
	readonly subscribers: Arrivals<Input>
}

// Follows a value for as long as one session lasts.
const followDuring = <Input, Output, Login, A extends Input, E extends Message>(
	{ arrivals, ended, scope }: Live<Input, Output, Login>,
	{ subscribe = Effect.void, initial, updates, matching = () => true, unsubscribe }: RemoteValue<A, E>,
) =>
	Stream.unwrap(
		Effect.gen(function* () {
			const isUpdate = isKind<Input, A>(updates)
			// Listen before asking, so nothing is missed in between.
			const queue = yield* arrivals.queue(
				(arrival): arrival is Arrival<Input> & { readonly input: A } =>
					isUpdate(arrival) && matching(arrival.input),
			)
			const unlessEnded = <B, E2>(effect: Effect.Effect<B, E2>) =>
				Effect.flatMap(ended, (gone) => (gone ? Effect.void : Effect.asVoid(effect)))
			if (unsubscribe) {
				// Whoever followed this is already gone, so the message belongs to the session.
				yield* Effect.addFinalizer(() =>
					unlessEnded(unsubscribe).pipe(
						Effect.ignore,
						Effect.interruptible,
						Effect.forkIn(scope, { startImmediately: true }),
					),
				)
			}
			const reply = { position: 0 }
			const start = Effect.andThen(
				subscribe,
				initial
					? Effect.map(initial, (input) => Option.some({ input, position: reply.position }))
					: Effect.succeedNone,
			).pipe(
				Effect.provideService(LatestReply, reply),
				// The updates can still arrive, so the value is not lost for good.
				Effect.catch(({ message }) =>
					unlessEnded(
						Effect.logWarning('Could not fetch a value from the device.').pipe(
							Effect.annotateLogs({ reason: message }),
						),
					).pipe(Effect.as(Option.none())),
				),
			)
			let newest = -1
			return Stream.merge(
				Stream.fromEffect(start).pipe(Stream.flatMap((first) => Stream.fromIterable(Option.toArray(first)))),
				Stream.fromQueue(queue),
			).pipe(
				Stream.filter(({ position }) => {
					const isNewer = position > newest
					newest = Math.max(newest, position)
					return isNewer
				}),
				Stream.map(({ input }) => input),
			)
		}),
	)

function makeOpen<Input, Output, Login, C, L>(protocol: Protocol<Input, Output, Login, C, L>) {
	const { parse, encode } = codec(protocol)
	const { login, loginTimeout = defaultLoginTimeout, heartbeat } = protocol

	const makeReader = () => {
		const reasons = new Set<string>()
		// Devices can repeat a message the module cannot use many times a second.
		const isNew = (reason: string) => {
			const fresh = !reasons.has(reason) && reasons.size < maxReasons
			reasons.add(reason)
			return fresh
		}
		return (message: string) =>
			parse(message).pipe(
				Effect.asSome,
				Effect.catch(({ message: reason }) => {
					const log = isNew(reason) ? Effect.logWarning : Effect.logDebug
					return log('Ignored an invalid device message.').pipe(
						Effect.annotateLogs({ reason }),
						Effect.as(Option.none<Input>()),
					)
				}),
				Effect.catchDefect((defect) => {
					const log = isNew(String(defect)) ? Effect.logError : Effect.logDebug
					return log('Ignored a device message because its decoder threw.', defect).pipe(
						Effect.as(Option.none<Input>()),
					)
				}),
			)
	}

	return Effect.fn('Session.open')(function* (transport: Transport, hub: Hub<Input, Output, Login>) {
		const scope = yield* Effect.scope
		const { listen, write } = yield* transport.open.pipe(failAfter(connectTimeout, 'Connection timed out'))
		const ended = yield* Deferred.make<never, ConnectionError>()
		let received = 0
		let accepted = 0

		// Pending requests hear a reply as soon as it arrives. Everybody else waits for listen, which runs
		// once the login has finished and the session's domains have started. Until then nothing is
		// turned away, since a full queue would also hold back the reply that setup is waiting for.
		const replies = makeSubscribers<Arrival<Input>, ConnectionError>()
		// Replacing the session or missing a heartbeat also has to end whatever is still waiting.
		yield* Effect.addFinalizer(() =>
			Deferred.fail(ended, offline).pipe(Effect.andThen(replies.fail(Cause.fail(offline)))),
		)
		const early = yield* Effect.acquireRelease(Queue.unbounded<Arrival<Input>, ConnectionError>(), Queue.shutdown)
		const inbox = yield* Effect.acquireRelease(
			Queue.bounded<Arrival<Input>, ConnectionError>(inboxCapacity),
			Queue.shutdown,
		)
		let delivering = false
		const read = makeReader()
		// Uninterruptible, because the first queue to fail makes the supervisor close this session.
		const end = Effect.fn('Session.end')(function* (cause: Cause.Cause<ConnectionError>) {
			yield* Deferred.failCause(ended, cause)
			// Each queue hands out what already arrived before it reports the failure.
			yield* replies.fail(cause)
			yield* Queue.failCause(early, cause)
			yield* Queue.failCause(inbox, cause)
		}, Effect.uninterruptible)
		const keep = (arrival: Arrival<Input>) =>
			Effect.suspend(() => {
				if (delivering) {
					return Queue.offer(inbox, arrival)
				}
				return Queue.sizeUnsafe(early) < maxEarly
					? Queue.offer(early, arrival)
					: end(Cause.fail(lost('Too many messages arrived before setup finished.')))
			})
		yield* listen((message) => {
			received++
			return read(message).pipe(
				Effect.flatMap(
					Option.match({
						onNone: () => Effect.void,
						onSome: (input) => {
							const arrival = { input, position: ++accepted, kinds: new Map(), used: false }
							return Effect.andThen(replies.publish(arrival), keep(arrival))
						},
					}),
				),
				Effect.asVoid,
			)
		}).pipe(
			Effect.andThen(lost('Connection closed')),
			Effect.catchCause(end),
			Effect.forkScoped({ startImmediately: true }),
		)

		const writes = yield* Semaphore.make(1)
		const send = (command: Output) =>
			encode(command).pipe(
				Effect.flatMap((message) =>
					write(message).pipe(failAfter(writeTimeout, 'The device is not accepting data.')),
				),
				Semaphore.withPermit(writes),
				Effect.raceFirst(Deferred.await(ended)),
			)

		const turns = yield* Semaphore.make(1)
		let overdue: Effect.Effect<unknown> = Effect.void
		const commands: Commands<Input, Output> = {
			send,
			request: <A extends Input>(
				command: Output,
				{ reply, matching, timeout = replyTimeout }: ReplyOptions<A>,
			) => {
				const isReply = isKind<Input, A>(reply)
				const candidates = replies.queue(
					(arrival): arrival is Arrival<Input> & { readonly input: A } =>
						isReply(arrival) && (!matching || matching(arrival.input)),
				)
				const exchange = Effect.gen(function* () {
					const queue = yield* candidates
					// Without an ID, a reply that comes too late looks like the answer to the next request.
					// Give it the same time again to arrive, and discard it.
					const discardLateReply = Effect.gen(function* () {
						if (yield* Deferred.isDone(ended)) {
							return
						}
						const fiber = yield* candidates.pipe(
							Effect.flatMap(Queue.take),
							// Stop listening as soon as it has come, or this would fill up and hold back the others.
							Effect.scoped,
							Effect.timeoutOption(timeout),
							Effect.ignore,
							// This starts in a finalizer, where nothing can be interrupted by default.
							Effect.interruptible,
							Effect.forkIn(scope, { startImmediately: true }),
						)
						overdue = Fiber.await(fiber)
					})
					yield* send(command)
					const take = Effect.gen(function* () {
						const arrival = yield* Queue.take(queue)
						arrival.used = true
						const latest = yield* LatestReply
						if (latest) {
							latest.position = arrival.position
						}
						return arrival.input
					})
					return yield* matching ? take : take.pipe(Effect.onError(() => discardLateReply))
				}).pipe(
					Effect.scoped,
					failAfter(timeout, `The device did not reply within ${Duration.format(timeout)}.`),
				)
				return matching
					? exchange
					: Semaphore.withPermit(turns)(
							Effect.andThen(
								Effect.suspend(() => overdue),
								exchange,
							),
						)
			},
		}

		const skipped: Arrival<Input>[] = []
		let loginResult: Login | undefined
		// Without a login, the type of its result is void.
		const isResult = (result: Login | undefined): result is Login => !login || result === loginResult
		if (login) {
			const next = Effect.fn('Session.next')(function* <A extends Input>(schema: Schema.Codec<A, unknown>) {
				const accepts = Schema.is(schema)
				for (const [index, { input, used }] of skipped.entries()) {
					if (!used && accepts(input)) {
						skipped.splice(index, 1)
						return input
					}
				}
				while (true) {
					const arrival = yield* Queue.take(early)
					if (!arrival.used && accepts(arrival.input)) {
						return arrival.input
					}
					skipped.push(arrival)
				}
			})
			loginResult = yield* login({ ...commands, next: (schema) => next(schema) }).pipe(
				Effect.mapError(asConnectionError),
				Effect.raceFirst(
					Deferred.await(ended).pipe(Effect.catch((error) => Effect.andThen(Effect.sleep(lastWords), error))),
				),
				failAfter(loginTimeout, `The login did not finish within ${Duration.format(loginTimeout)}.`),
			)
		}
		if (!isResult(loginResult)) {
			return yield* Effect.die(new Error('The login has no result.'))
		}
		const arrivals = makeSubscribers<Arrival<Input>>()
		const session: LiveSession<Input, Output, Login> = {
			...commands,
			receive: receiveFrom(arrivals),
			address: transport.key,
			login: loginResult,
		}
		yield* Effect.acquireRelease(
			SubscriptionRef.set(hub.current, Option.some({ session, arrivals, ended: Deferred.isDone(ended), scope })),
			() => SubscriptionRef.set(hub.current, Option.none()),
		)

		const publish = (arrival: Arrival<Input>) =>
			Effect.andThen(hub.subscribers.publish(arrival), arrivals.publish(arrival))
		const deliver = Effect.gen(function* () {
			// Later messages go to the bounded queue, so a slow module slows the device instead of using up memory.
			delivering = true
			const waiting = [...skipped]
			for (let next = Queue.takeUnsafe(early); next && Exit.isSuccess(next); next = Queue.takeUnsafe(early)) {
				waiting.push(next.value)
			}
			for (const arrival of waiting) {
				yield* publish(arrival)
			}
			while (true) {
				yield* publish(yield* Queue.take(inbox))
			}
		})
		const lostConnection = Deferred.await(ended)
		if (!heartbeat) {
			return { session, listen: deliver, lost: lostConnection }
		}
		// The clock runs even while the command itself is stuck behind a blocked write.
		const { every, command, reply } = heartbeat
		const ask: Effect.Effect<unknown, SendError> = reply
			? // Without a reply, the clock below decides.
				Effect.ignore(commands.request(command, { reply, timeout: every }))
			: send(command)
		const beat = Effect.gen(function* () {
			while (true) {
				const before = received
				yield* ask.pipe(
					Effect.mapError(asConnectionError),
					Effect.andThen(Effect.never),
					Effect.timeoutOption(every),
				)
				if (received === before) {
					return yield* lost('The device stopped responding.')
				}
			}
		})
		return { session, listen: Effect.raceFirst(deliver, beat), lost: lostConnection }
	})
}

// Describe a remote once. `yield* RemoteSession` is the live session, for domains that run while it is connected.
// `RemoteSession.send` and the others work anywhere, and use the session that is open at that moment.
const Service =
	<Self>() =>
	<const Id extends string, Input, Output, Login = void, C = never, L = never>(
		id: Id,
		protocol: Protocol<Input, Output, Login, C, L>,
	) => {
		const open = makeOpen(protocol)
		const hubs = new WeakMap<object, Hub<Input, Output, Login>>()
		const hub = Effect.gen(function* () {
			const module = yield* ModuleContext
			const existing = hubs.get(module)
			if (existing) {
				return existing
			}
			const current = yield* SubscriptionRef.make(Option.none<Live<Input, Output, Login>>())
			// Somebody else may have made one in the meantime.
			const shared = hubs.get(module) ?? { current, subscribers: makeSubscribers<Arrival<Input>>() }
			hubs.set(module, shared)
			return shared
		})
		const current = hub.pipe(
			Effect.flatMap(({ current }) => SubscriptionRef.get(current)),
			Effect.flatMap((live) => (Option.isSome(live) ? Effect.succeed(live.value.session) : offline)),
		)
		return class extends Context.Service<Self, LiveSession<Input, Output, Login>>()(id) {
			static readonly tag: Context.Key<Self, LiveSession<Input, Output, Login>> = this
			/** Uses the current session. Fails with ConnectionError while offline. */
			static readonly send = (command: Output) => Effect.flatMap(current, (session) => session.send(command))
			static readonly request = <A extends Input>(command: Output, options: ReplyOptions<A>) =>
				Effect.flatMap(current, (session) => session.request(command, options))
			/** Follows one kind of message across reconnects. */
			static readonly receive = <A extends Input>(schema: Schema.Codec<A, unknown>) =>
				Stream.unwrap(Effect.map(hub, ({ subscribers }) => receiveFrom(subscribers)(schema)))
			/**
			 * Follows values on the remote that have to be subscribed to, one for each key. It subscribes again after
			 * a reconnect, and everybody who follows the same key shares it. None while the value is not known.
			 */
			static readonly subscription = <Key, A extends Input, E extends Message>(
				describe: (session: LiveSession<Input, Output, Login>, key: Key) => RemoteValue<A, E>,
			): Effect.Effect<(key: Key) => Stream.Stream<Option.Option<A>>, never, ModuleContext | Scope.Scope> => {
				const lookup = Effect.fn('Session.subscription')(function* (key: Key) {
					const { current } = yield* hub
					const value = yield* SubscriptionRef.make(Option.none<A>())
					yield* SubscriptionRef.changes(current).pipe(
						Stream.switchMap(
							Option.match({
								onNone: () => Stream.make(Option.none<A>()),
								onSome: (live) =>
									followDuring(live, describe(live.session, key)).pipe(Stream.map(Option.some)),
							}),
						),
						Stream.runForEach((next) => SubscriptionRef.set(value, next)),
						Effect.forkScoped({ startImmediately: true }),
					)
					return value
				})
				return Effect.map(
					RcMap.make({ lookup, idleTimeToLive: subscriptionLinger }),
					(values) => (key) =>
						Stream.unwrap(Effect.map(RcMap.get(values, key), SubscriptionRef.changes)).pipe(Stream.changes),
				)
			}
			static readonly attempt = Effect.gen(function* () {
				const target = yield* protocol.connect
				const transport = Option.isOption(target) ? target : Option.some(target)
				const dependsOn = yield* protocol.dependsOn ?? Effect.void
				const shared = yield* hub
				return Option.map(transport, (transport): Attempt<LiveSession<Input, Output, Login>, L> => ({
					identity: [transport.key, transport.target, dependsOn],
					open: open(transport, shared),
					openTimeout: Duration.sum(connectTimeout, protocol.loginTimeout ?? defaultLoginTimeout),
				}))
			})
			/**
			 * Connects when the settings allow it, and reconnects when needed. These domains run as long as each
			 * session lasts, and get it with `yield*`. List it with the other domains of the module.
			 */
			static readonly whileConnected = <D extends readonly Mountable<unknown>[] = readonly []>(domains?: D) =>
				whileConnected({ tag: this.tag, attempt: this.attempt }, domains)
		}
	}

export const Session = {
	/** Describes a remote: how to connect, how to log in, and the messages in both directions. */
	Service,
}
