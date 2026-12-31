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
	Schema,
	Semaphore,
	Stream,
} from 'effect'
import { Json } from './json.ts'
import type { Transport } from './connection.ts'
import { ConnectionError } from './connection-error.ts'
import { ModuleContext } from './module-context.ts'
import type { Attempt } from './session.ts'
import type { InvalidSettings } from './settings.ts'
import { makeSubscribers } from './subscribers.ts'

interface Heartbeat<Output> {
	readonly every: Duration.Duration
	readonly command: Output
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
	readonly heartbeat?: Heartbeat<Output>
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
export interface RpcSession<Input, Output, Login = void> extends Commands<Input, Output>, Messages<Input> {
	readonly address: string
	/** What the login returned. */
	readonly login: Login
}

const replyTimeout = Duration.seconds(5)
const writeTimeout = Duration.seconds(10)
const connectTimeout = Duration.seconds(10)
const defaultLoginTimeout = Duration.seconds(10)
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
	used: boolean
}

function codec<Input, Output, Login, C, L>(protocol: Protocol<Input, Output, Login, C, L>) {
	return protocol.format === 'text'
		? {
				parse: Schema.decodeUnknownEffect(protocol.incoming),
				encode: Schema.encodeEffect(protocol.outgoing),
			}
		: { parse: Json.parse(protocol.incoming), encode: Json.stringify(protocol.outgoing) }
}

const receiveFrom =
	<Input>(subscribers: ReturnType<typeof makeSubscribers<Input>>): Messages<Input>['receive'] =>
	<A extends Input>(schema: Schema.Codec<A, unknown>) => {
		const accepts = Schema.is(schema)
		return Stream.unwrap(
			Effect.map(
				subscribers.queue((input): input is A => accepts(input)),
				Stream.fromQueue,
			),
		)
	}

// What outlives a single session.
const makeHub = <Input, Output, Login>() => ({
	current: Option.none<RpcSession<Input, Output, Login>>(),
	subscribers: makeSubscribers<Input>(),
})
type Hub<Input, Output, Login> = ReturnType<typeof makeHub<Input, Output, Login>>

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

	return Effect.fn('Rpc.open')(function* (transport: Transport, hub: Hub<Input, Output, Login>) {
		const scope = yield* Effect.scope
		const { listen, write } = yield* transport.open.pipe(failAfter(connectTimeout, 'Connection timed out'))
		const ended = yield* Deferred.make<never, ConnectionError>()
		let received = 0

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
		const end = Effect.fn('Rpc.end')(function* (cause: Cause.Cause<ConnectionError>) {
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
							const arrival = { input, used: false }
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
				const isReply = Schema.is(reply)
				const candidates = replies.queue((arrival): arrival is Arrival<Input> & { readonly input: A } =>
					isReply(arrival.input),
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
						while (true) {
							const arrival = yield* Queue.take(queue)
							if (!matching || matching(arrival.input)) {
								arrival.used = true
								return arrival.input
							}
						}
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
			const next = Effect.fn('Rpc.next')(function* <A extends Input>(schema: Schema.Codec<A, unknown>) {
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
		const own = makeSubscribers<Input>()
		const session: RpcSession<Input, Output, Login> = {
			...commands,
			receive: receiveFrom(own),
			address: transport.key,
			login: loginResult,
		}
		yield* Effect.acquireRelease(
			Effect.sync(() => {
				hub.current = Option.some(session)
			}),
			() =>
				Effect.sync(() => {
					hub.current = Option.none()
				}),
		)

		const publish = (input: Input) => Effect.andThen(hub.subscribers.publish(input), own.publish(input))
		const deliver = Effect.gen(function* () {
			// Later messages go to the bounded queue, so a slow module slows the device instead of using up memory.
			delivering = true
			const waiting = [...skipped]
			for (let next = Queue.takeUnsafe(early); next && Exit.isSuccess(next); next = Queue.takeUnsafe(early)) {
				waiting.push(next.value)
			}
			for (const { input } of waiting) {
				yield* publish(input)
			}
			while (true) {
				yield* publish((yield* Queue.take(inbox)).input)
			}
		})
		const lostConnection = Deferred.await(ended)
		if (!heartbeat) {
			return { session, listen: deliver, lost: lostConnection }
		}
		// The clock runs even while the command itself is stuck behind a blocked write.
		const beat = Effect.gen(function* () {
			while (true) {
				const before = received
				yield* send(heartbeat.command).pipe(
					Effect.mapError(asConnectionError),
					Effect.andThen(Effect.never),
					Effect.timeoutOption(heartbeat.every),
				)
				if (received === before) {
					return yield* lost('The device stopped responding.')
				}
			}
		})
		return { session, listen: Effect.raceFirst(deliver, beat), lost: lostConnection }
	})
}

// Describe a remote once. `yield* RemoteSession` is the live session, for domains that a supervisor starts.
// `RemoteSession.send` and the others work anywhere, and use the session that is open at that moment.
const SessionClass =
	<Self>() =>
	<const Id extends string, Input, Output, Login = void, C = never, L = never>(
		id: Id,
		protocol: Protocol<Input, Output, Login, C, L>,
	) => {
		const open = makeOpen(protocol)
		const hubs = new WeakMap<object, Hub<Input, Output, Login>>()
		const hub = Effect.map(ModuleContext, (module) => {
			const existing = hubs.get(module) ?? makeHub<Input, Output, Login>()
			hubs.set(module, existing)
			return existing
		})
		const current = Effect.flatMap(hub, ({ current }) =>
			Option.isSome(current) ? Effect.succeed(current.value) : offline,
		)
		return class extends Context.Service<Self, RpcSession<Input, Output, Login>>()(id) {
			static readonly tag: Context.Key<Self, RpcSession<Input, Output, Login>> = this
			/** Uses the current session. Fails with ConnectionError while offline. */
			static readonly send = (command: Output) => Effect.flatMap(current, (session) => session.send(command))
			static readonly request = <A extends Input>(command: Output, options: ReplyOptions<A>) =>
				Effect.flatMap(current, (session) => session.request(command, options))
			/** Follows one kind of message across reconnects. */
			static readonly receive = <A extends Input>(schema: Schema.Codec<A, unknown>) =>
				Stream.unwrap(Effect.map(hub, ({ subscribers }) => receiveFrom(subscribers)(schema)))
			static readonly attempt = Effect.gen(function* () {
				const target = yield* protocol.connect
				const transport = Option.isOption(target) ? target : Option.some(target)
				const dependsOn = yield* protocol.dependsOn ?? Effect.void
				const shared = yield* hub
				return Option.map(transport, (transport): Attempt<RpcSession<Input, Output, Login>, L> => ({
					identity: [transport.key, transport.target, dependsOn],
					open: open(transport, shared),
					openTimeout: Duration.sum(connectTimeout, protocol.loginTimeout ?? defaultLoginTimeout),
				}))
			})
		}
	}

export const Rpc = { Session: SessionClass }
