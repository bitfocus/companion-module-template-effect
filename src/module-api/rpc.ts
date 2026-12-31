import { Context, Deferred, Effect, Layer, Option, PubSub, Ref, Schema, Semaphore, Stream } from 'effect'
import { ConnectionError, type Session, type Transport } from './connection.ts'
import { ModuleApi } from './module-api.ts'

interface Protocol<Input, Output> {
	readonly incoming: Schema.Codec<Input, unknown>
	readonly outgoing: Schema.Codec<Output, unknown>
}

export interface RpcClient<Input, Output> {
	// A command belongs to the session in which it started. It is never replayed.
	readonly send: (command: Output) => Effect.Effect<void, ConnectionError | Schema.SchemaError>
	// Follow one kind of message. Subscriptions survive reconnects.
	readonly receive: <A extends Input>(schema: Schema.Codec<A, unknown>) => Stream.Stream<A>
	// Speak this protocol over a transport.
	readonly session: (transport: Transport) => Session
}

const make = Effect.fn('Rpc.make')(function* <Input, Output>(protocol: Protocol<Input, Output>) {
	const api = yield* ModuleApi
	const encode = api.json.stringify(protocol.outgoing)
	const parse = api.json.parse(protocol.incoming)
	const messages = yield* Effect.acquireRelease(PubSub.bounded<Input>(256), PubSub.shutdown)
	const offline = new ConnectionError({ kind: 'transient', message: 'The device is disconnected.' })
	type Send = RpcClient<Input, Output>['send']
	const active = yield* Ref.make(Option.none<Send>())

	const publish = (message: string) =>
		parse(message).pipe(
			Effect.flatMap((input) => PubSub.publish(messages, input)),
			Effect.catch(() => Effect.logWarning('Ignored an invalid device message.')),
			Effect.asVoid,
		)
	const session = ({ key, open }: Transport): Session => ({
		key,
		open: Effect.gen(function* () {
			const { listen, write } = yield* open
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
			return { listen: listen(publish) }
		}),
	})
	const send = Effect.fn('Rpc.send')(function* (command: Output) {
		const current = yield* Ref.get(active)
		if (Option.isNone(current)) {
			return yield* offline
		}
		yield* current.value(command)
	})
	const client: RpcClient<Input, Output> = {
		send,
		receive: (schema) => Stream.fromPubSub(messages).pipe(Stream.filter(Schema.is(schema))),
		session,
	}
	return client
})

// Declare one service per device protocol. Each module instance gets its own client.
const Service =
	<Self>() =>
	<const Id extends string, Input, Output>(id: Id, protocol: Protocol<Input, Output>) =>
		class extends Context.Service<Self, RpcClient<Input, Output>>()(id) {
			static readonly make = make(protocol)
			static readonly layer = Layer.effect(this, this.make)
		}

export const Rpc = { make, Service }
