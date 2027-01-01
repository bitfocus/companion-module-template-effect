import { type Cause, Duration, Effect, Option, Queue } from 'effect'

const capacity = 256
const patience = Duration.seconds(1)

interface Subscriber<Item, E> {
	// Nothing to run when there was room, which keeps thousands of subscribers cheap.
	readonly offer: (item: Item) => Effect.Effect<void> | undefined
	readonly fail: (cause: Cause.Cause<E>) => Effect.Effect<unknown>
}

// Every subscriber gets its own queue. A slow one holds the others back only briefly. After that it
// loses its oldest messages, so one stuck reaction cannot stop the device for everybody else.
export function makeSubscribers<Item, E = never>() {
	const subscribers = new Set<Subscriber<Item, E>>()

	const queue = Effect.fn('Session.subscribe')(function* <A extends Item>(accepts: (item: Item) => item is A) {
		const items = yield* Effect.acquireRelease(Queue.bounded<A, E>(capacity), Queue.shutdown)
		let behind = false
		const replaceOldest = (item: A) =>
			Effect.sync(() => {
				Queue.takeUnsafe(items)
				Queue.offerUnsafe(items, item)
			})
		const waitForRoom = (item: A) =>
			Queue.offer(items, item).pipe(
				Effect.timeoutOption(patience),
				Effect.flatMap(
					Option.match({
						onSome: () => Effect.void,
						onNone: () => {
							behind = true
							return Effect.logWarning(
								'A subscriber is stuck or too slow, so it is losing its oldest device messages.',
							).pipe(Effect.andThen(replaceOldest(item)))
						},
					}),
				),
			)
		const subscriber: Subscriber<Item, E> = {
			offer: (item) => {
				if (!accepts(item)) {
					return undefined
				}
				if (Queue.offerUnsafe(items, item)) {
					behind = false
					return undefined
				}
				return behind ? replaceOldest(item) : waitForRoom(item)
			},
			// Items that already arrived are handed out before the failure.
			fail: (cause) => Queue.failCause(items, cause),
		}
		yield* Effect.acquireRelease(
			Effect.sync(() => subscribers.add(subscriber)),
			() => Effect.sync(() => subscribers.delete(subscriber)),
		)
		return items
	})

	return {
		queue,
		publish: (item: Item) =>
			Effect.suspend(() => {
				const waiting = [...subscribers].flatMap(({ offer }) => offer(item) ?? [])
				return waiting.length ? Effect.all(waiting, { discard: true }) : Effect.void
			}),
		fail: (cause: Cause.Cause<E>) => Effect.forEach([...subscribers], ({ fail }) => fail(cause), { discard: true }),
	}
}
