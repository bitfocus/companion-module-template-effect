import { Context, Effect, Layer, Option } from 'effect'
import { LiveMap } from '../../../../src/module-api/index.ts'
import type { InputId, OutputId, SerialId } from '../config.ts'
import { Problem } from '../problem.ts'

export type Lock = 'unlocked' | 'ours' | 'others'
export const isLocked = (lock: Lock) => lock !== 'unlocked'

const maxHistory = 20

/** The routes and locks of one kind of port, as the hub itself reports them. */
const makeMatrix = Effect.fn('Hub.matrix')(function* <Destination, Source>() {
	const routes = yield* LiveMap.make<Destination, Source>()
	const locks = yield* LiveMap.make<Destination, Lock>()
	// The sources that each destination showed before, with the latest one last.
	const history = yield* LiveMap.make<Destination, readonly Source[]>()
	// Going back is not a new step in the history.
	const returning = new Map<Destination, Source>()

	const reportRoutes = Effect.fn('Hub.reportRoutes')(function* (
		rows: readonly (readonly [Destination, Source | undefined])[],
	) {
		for (const [destination, source] of rows) {
			const before = Option.getOrUndefined(yield* routes.get(destination))
			if (before !== undefined && before !== source && returning.get(destination) !== source) {
				const earlier = Option.getOrElse(yield* history.get(destination), () => [])
				yield* history.set([[destination, [...earlier, before].slice(-maxHistory)]])
			}
			returning.delete(destination)
		}
		yield* routes.set(rows)
	})

	/** Goes back one step in the history. Pressing it again goes back further. */
	const goBack = Effect.fn('Hub.goBack')(function* <E, R>(
		destination: Destination,
		route: (source: Source) => Effect.Effect<void, E, R>,
	) {
		const earlier = Option.getOrElse(yield* history.get(destination), () => [])
		const target = earlier.at(-1)
		if (target === undefined) {
			return yield* new Problem({ message: 'This destination has no previous route yet.' })
		}
		yield* history.set([[destination, earlier.slice(0, -1)]])
		returning.set(destination, target)
		yield* route(target).pipe(
			Effect.onError(() => {
				returning.delete(destination)
				return history.set([[destination, earlier]])
			}),
		)
	})

	return {
		routes,
		locks,
		history,
		reportRoutes,
		goBack,
		forget: Effect.all([routes.clear, locks.clear, history.clear], { discard: true }),
	}
})
export type Matrix<Destination, Source> = Effect.Success<ReturnType<typeof makeMatrix<Destination, Source>>>

/** The live state of the hub. Nothing is known while it is offline. */
export class Hub extends Context.Service<
	Hub,
	{ readonly video: Matrix<OutputId, InputId>; readonly serial: Matrix<SerialId, SerialId> }
>()('videohub/Hub') {
	static readonly layer = Layer.effect(
		this,
		Effect.all({
			video: makeMatrix<OutputId, InputId>(),
			serial: makeMatrix<SerialId, SerialId>(),
		}),
	)
}
