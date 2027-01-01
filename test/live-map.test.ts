import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Duration, Effect, Option, Schema, type Scope, Stream } from 'effect'
import { TestClock } from 'effect/testing'
import { LiveMap, Variables } from '../src/module-api/index.ts'

const tick = TestClock.adjust(Duration.millis(1)).pipe(Effect.repeat({ times: 3 }), Effect.asVoid)
const run = <E>(program: Effect.Effect<void, E, Scope.Scope>) =>
	Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(TestClock.layer())))
// Collects what a stream emits, and how often it was woken to look.
const watch = Effect.fn('Test.watch')(function* <A>(stream: Stream.Stream<A>) {
	const seen: A[] = []
	yield* stream.pipe(
		Stream.runForEach((value) => Effect.sync(() => seen.push(value))),
		Effect.forkScoped({ startImmediately: true }),
	)
	return seen
})

await test('a follower hears only about its own key, starting with the current value', () =>
	run(
		Effect.gen(function* () {
			const routes = yield* LiveMap.make<number, string>()
			yield* routes.set([[1, 'a']])
			const first = yield* watch(routes.follow(1))
			const second = yield* watch(routes.follow(2))
			const all = yield* watch(routes.changes.pipe(Stream.map((values) => [...values])))
			yield* tick
			assert.deepEqual(first, [Option.some('a')])
			assert.deepEqual(second, [Option.none()])
			yield* routes.set([
				[1, 'a'],
				[2, 'b'],
				[3, 'c'],
			])
			yield* tick
			yield* routes.set([[2, 'b']])
			yield* tick
			yield* routes.set([[2, undefined]])
			yield* tick
			yield* routes.clear
			yield* tick
			assert.deepEqual(first, [Option.some('a'), Option.none()])
			assert.deepEqual(second, [Option.none(), Option.some('b'), Option.none()])
			assert.deepEqual(all, [
				[[1, 'a']],
				[
					[1, 'a'],
					[2, 'b'],
					[3, 'c'],
				],
				[
					[1, 'a'],
					[3, 'c'],
				],
				[],
			])
			assert.deepEqual(yield* routes.get(1), Option.none())
		}),
	))

await test('a slow follower skips what is out of date, and ends with the latest value', () =>
	run(
		Effect.gen(function* () {
			const levels = yield* LiveMap.make<string, number>()
			const seen: unknown[] = []
			yield* levels.follow('master').pipe(
				Stream.runForEach((value) =>
					Effect.sync(() => seen.push(Option.getOrNull(value))).pipe(
						Effect.andThen(Effect.sleep(Duration.millis(50))),
					),
				),
				Effect.forkScoped({ startImmediately: true }),
			)
			for (let level = 1; level <= 100; level++) {
				yield* levels.set([['master', level]])
				yield* TestClock.adjust(Duration.millis(1))
			}
			yield* TestClock.adjust(Duration.millis(200))
			assert.equal(seen.at(-1), 100)
			assert.ok(seen.length <= 5, `${seen.length} values`)
		}),
	))

await test('a change to one variable leaves those who follow another alone', () =>
	run(
		Effect.gen(function* () {
			const state = yield* Variables.make(Schema.Struct({ level: Schema.Int, name: Schema.String }))
			let woken = 0
			const names = yield* watch(
				state.changes('name').pipe(
					Stream.map(({ name }) => {
						woken++
						return name
					}),
				),
			)
			const both = yield* watch(state.changes('level', 'name'))
			yield* state.update({ name: 'Lamp' })
			yield* tick
			for (const level of [1, 2, 3]) {
				yield* state.update({ level })
				yield* tick
			}
			assert.deepEqual(names, ['Lamp'])
			assert.equal(woken, 1)
			assert.deepEqual(
				both.map(({ level }) => level),
				[1, 2, 3],
			)
		}),
	))
