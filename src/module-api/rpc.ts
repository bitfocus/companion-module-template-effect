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
import { ModuleApi } from './module-api.ts'
import type { Session, Transport } from './connection.ts'
import { ConnectionError } from './connection-error.ts'
import { makeSubscribers } from './subscribers.ts'

interface Heartbeat<Output> {
	readonly every: Duration.Duration
	readonly command: Output
}

// JSON is the default. A text protocol decodes and encodes each message as a string.
type Protocol<Input, Output> = {
	// The connection counts as lost when nothing at all arrives between two of these.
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

export interface ReplyOptions<A> {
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

// A login talks to the device before anything else can. Messages that arrive meanwhile are kept,
// and delivered in order once the session's controls are mounted.
export interface HandshakeSession<Input, Output> extends Commands<Input, Output> {
	// The oldest message of this kind that this login has not used yet, or the next one to arrive.
	readonly next: <A extends Input>(schema: Schema.Codec<A, unknown>) => Effect.Effect<A, ConnectionError>
}
export interface SessionOptions<Input, Output> {
	readonly handshake?: (session: HandshakeSession<Input, Output>) => Effect.Effect<unknown, SendError>
	readonly handshakeTimeout?: Duration.Duration
}

export interface RpcClient<Input, Output> extends Commands<Input, Output> {
	// Follow one kind of message. Subscriptions survive reconnects.
	readonly receive: <A extends Input>(schema: Schema.Codec<A, unknown>) => Stream.Stream<A>
	// Speak this protocol over a transport.
	readonly session: (transport: Transport, options?: SessionOptions<Input, Output>) => Session
}

const replyTimeout = Duration.seconds(5)
const writeTimeout = Duration.seconds(10)
const connectTimeout = Duration.seconds(10)
const loginTimeout = Duration.seconds(10)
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
const invalidCommand = ({ message }: Schema.SchemaError) => new ConnectionError({ kind: 'configuration', message })

// A request takes its reply, so a login does not see the same message again.
interface Arrival<Input> {
	readonly input: Input
	used: boolean
}

function codec<Input, Output>(api: ModuleApi['Service'], protocol: Protocol<Input, Output>) {
	return protocol.format === 'text'
		? {
				parse: Schema.decodeUnknownEffect(protocol.incoming),
				encode: Schema.encodeEffect(protocol.outgoing),
			}
		: { parse: api.json.parse(protocol.incoming), encode: api.json.stringify(protocol.outgoing) }
}

const make = Effect.fn('Rpc.make')(function* <Input, Output>(protocol: Protocol<Input, Output>) {
	const { parse, encode } = codec(yield* ModuleApi, protocol)
	const subscribers = makeSubscribers<Input>()
	// The newest open session sends. When it closes, an older one that is still open takes over.
	const sessions: Commands<Input, Output>[] = []
	let closed = false
	yield* Effect.addFinalizer(() =>
		Effect.sync(() => {
			closed = true
		}),
	)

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

	const open = Effect.fn('Rpc.open')(function* (
		transport: Transport,
		{ handshake, handshakeTimeout = loginTimeout }: SessionOptions<Input, Output>,
	) {
		// Effect.provide(layer) closes the layer when make returns, which would lose every message.
		if (closed) {
			return yield* Effect.die(
				new Error(
					'The device is already closed. Provide it in make with its own provide, such as Device.provide.',
				),
			)
		}
		const scope = yield* Effect.scope
		const { listen, write } = yield* transport.open.pipe(failAfter(connectTimeout, 'Connection timed out'))
		const ended = yield* Deferred.make<never, ConnectionError>()
		let received = 0

		// Pending requests hear a reply as soon as it arrives. Everybody else waits for listen, which runs
		// once the login has finished and the session's controls are mounted. Until then nothing is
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
		if (handshake) {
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
			yield* handshake({ ...commands, next: (schema) => next(schema) }).pipe(
				Effect.catchTag('SchemaError', invalidCommand),
				Effect.raceFirst(
					Deferred.await(ended).pipe(Effect.catch((error) => Effect.andThen(Effect.sleep(lastWords), error))),
				),
				failAfter(handshakeTimeout, `The login did not finish within ${Duration.format(handshakeTimeout)}.`),
			)
		}
		yield* Effect.acquireRelease(
			Effect.sync(() => sessions.push(commands)),
			() =>
				Effect.sync(() => {
					sessions.splice(sessions.indexOf(commands), 1)
				}),
		)

		const deliver = Effect.gen(function* () {
			// Later messages go to the bounded queue, so a slow module slows the device instead of using up memory.
			delivering = true
			const waiting = [...skipped]
			for (let next = Queue.takeUnsafe(early); next && Exit.isSuccess(next); next = Queue.takeUnsafe(early)) {
				waiting.push(next.value)
			}
			for (const { input } of waiting) {
				yield* subscribers.publish(input)
			}
			while (true) {
				yield* subscribers.publish((yield* Queue.take(inbox)).input)
			}
		})
		const { heartbeat } = protocol
		if (!heartbeat) {
			return { listen: deliver, lost: Deferred.await(ended) }
		}
		// The clock runs even while the command itself is stuck behind a blocked write.
		const beat = Effect.gen(function* () {
			while (true) {
				const before = received
				yield* send(heartbeat.command).pipe(
					Effect.catchTag('SchemaError', invalidCommand),
					Effect.andThen(Effect.never),
					Effect.timeoutOption(heartbeat.every),
				)
				if (received === before) {
					return yield* lost('The device stopped responding.')
				}
			}
		})
		return { listen: Effect.raceFirst(deliver, beat), lost: Deferred.await(ended) }
	})

	const current = Effect.suspend(() => {
		const session = sessions.at(-1)
		return session ? Effect.succeed(session) : offline
	})
	const client: RpcClient<Input, Output> = {
		send: (command) => Effect.flatMap(current, (session) => session.send(command)),
		request: (command, options) => Effect.flatMap(current, (session) => session.request(command, options)),
		receive: <A extends Input>(schema: Schema.Codec<A, unknown>) => {
			const accepts = Schema.is(schema)
			return Stream.unwrap(
				Effect.map(
					subscribers.queue((input): input is A => accepts(input)),
					Stream.fromQueue,
				),
			)
		},
		session: (transport, options = {}) => ({
			key: transport.key,
			open: open(transport, options),
			openTimeout: Duration.sum(connectTimeout, options.handshakeTimeout ?? loginTimeout),
		}),
	}
	return client
})

// Declare one service per device protocol. Each module instance gets its own client.
// Provide it in the module's make with Device.provide.
const Service =
	<Self>() =>
	<const Id extends string, Input, Output>(id: Id, protocol: Protocol<Input, Output>) =>
		class extends Context.Service<Self, RpcClient<Input, Output>>()(id) {
			static readonly make = make(protocol)
			// Keeps the client open for as long as the module instance.
			static readonly provide = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
				Effect.provideServiceEffect(effect, this, this.make)
		}

export const Rpc = { make, Service }
