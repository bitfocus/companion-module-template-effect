import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Duration, Effect, Fiber, PubSub, type Scope, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import { Live } from '../src/module-api/index.ts'

const tick = TestClock.adjust(Duration.millis(1)).pipe(Effect.repeat({ times: 3 }), Effect.asVoid)
const run = <E>(program: Effect.Effect<void, E, Scope.Scope>) =>
	Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(TestClock.layer())))

interface Mute {
	readonly input: number
	readonly on: boolean
}

// Follows input 1, and records what a button would see.
const followMute = Effect.fn('Test.follow')(function* <E>(
	fetch: (mutes: PubSub.PubSub<Mute>) => Effect.Effect<boolean, E>,
) {
	const mutes = yield* PubSub.unbounded<Mute>()
	const seen: boolean[] = []
	let listening = 0
	const updates = Stream.suspend(() => {
		listening++
		return Stream.fromPubSub(mutes)
	}).pipe(
		Stream.filter(({ input }) => input === 1),
		Stream.map(({ on }) => on),
		Stream.ensuring(
			Effect.sync(() => {
				listening--
			}),
		),
	)
	const fiber = yield* Live.from({ initial: fetch(mutes), updates }).pipe(
		Stream.runForEach((on) => Effect.sync(() => seen.push(on))),
		Effect.forkScoped({ startImmediately: true }),
	)
	return { seen, fiber, listening: () => listening, publish: (mute: Mute) => PubSub.publish(mutes, mute) }
})

await test('the fetched value comes first, and then the updates that match', () =>
	run(
		Effect.gen(function* () {
			const { seen, fiber, listening, publish } = yield* followMute(() => Effect.succeed(true))
			yield* tick
			assert.deepEqual(seen, [true])
			yield* publish({ input: 2, on: true })
			yield* publish({ input: 1, on: false })
			yield* tick
			assert.deepEqual(seen, [true, false])
			yield* Fiber.interrupt(fiber)
			assert.equal(listening(), 0)
		}),
	))

await test('an update during the fetch is not missed, and wins over the fetched value', () =>
	run(
		Effect.gen(function* () {
			// It arrives as early as it can, right when the fetch begins.
			const { seen, publish } = yield* followMute((mutes) =>
				PubSub.publish(mutes, { input: 1, on: true }).pipe(
					Effect.andThen(Effect.sleep(Duration.seconds(1))),
					Effect.as(false),
				),
			)
			yield* tick
			// The button does not have to wait for the fetch.
			assert.deepEqual(seen, [true])
			yield* TestClock.adjust(Duration.seconds(2))
			assert.deepEqual(seen, [true])
			yield* publish({ input: 1, on: false })
			yield* tick
			assert.deepEqual(seen, [true, false])
		}),
	))

await test('a failed fetch ends the stream, unless an update already came', () =>
	run(
		Effect.gen(function* () {
			const fail = Effect.andThen(Effect.sleep(Duration.seconds(1)), Effect.fail({ message: 'No answer' }))
			const alone = yield* followMute(() => fail)
			const updated = yield* followMute(() => fail)
			yield* tick
			yield* updated.publish({ input: 1, on: true })
			yield* TestClock.adjust(Duration.seconds(2))
			assert.deepEqual(yield* Effect.flip(Fiber.join(alone.fiber)), { message: 'No answer' })
			assert.equal(alone.listening(), 0)
			yield* updated.publish({ input: 1, on: false })
			yield* tick
			assert.deepEqual(updated.seen, [true, false])
		}),
	))
