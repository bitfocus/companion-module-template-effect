import type { CompanionVariableValue } from '@companion-module/base'
import { Effect, type Fiber, Option, Stream } from 'effect'
import type { DomainServices } from './domain.ts'
import { makeListed } from './domain-variables.ts'
import { type Message, keepFollowing, stopFollowing } from './keep-following.ts'

type Followed = Stream.Stream<CompanionVariableValue, Message, DomainServices>
interface VariableOptions {
	/** What people see in the list of variables. */
	readonly name: string
	/** What it shows, or a stream when it changes more often than the list it is in. */
	readonly value: CompanionVariableValue | Followed
}
/** One variable, for a domain where the device decides which ones exist. */
export interface Variable extends VariableOptions {
	readonly id: string
}
export const Variable = {
	make: (id: string, options: VariableOptions): Variable => ({ ...options, id }),
}

interface Tracked {
	readonly source: Variable['value']
	// Nothing until the stream has its first value.
	current: Option.Option<CompanionVariableValue>
	fiber?: Fiber.Fiber<void>
}

/** Follows the variables in the latest list. A value waits until Companion knows its variable. */
export const trackVariables = Effect.fn('Variable.track')(function* (changed: Effect.Effect<void>) {
	const lifetime = yield* Effect.scope
	const outbox = yield* makeListed()
	const tracked = new Map<string, Tracked>()
	let latest: readonly Variable[] = []
	let offered = latest
	let known = new Map<string, string>()

	const follow = (id: string, entry: Tracked, source: Followed) => {
		const show = (value: CompanionVariableValue) =>
			Effect.suspend(() => {
				if (tracked.get(id) !== entry) {
					return Effect.void
				}
				entry.current = Option.some(value)
				return known.has(id) ? outbox.set([[id, value]]) : Effect.void
			})
		return keepFollowing(source, show, show(undefined)).pipe(
			Effect.annotateLogs({ variable: id }),
			Effect.forkIn(lifetime, { startImmediately: true }),
		)
	}
	const show = Effect.suspend(() => {
		outbox.keep(known)
		return outbox.set(
			[...known.keys()].flatMap((id) =>
				Option.match(tracked.get(id)?.current ?? Option.none(), {
					onNone: () => [],
					onSome: (value) => [[id, value] as const],
				}),
			),
		)
	})
	const update = Effect.fn('Variable.update')(function* (variables: readonly Variable[]) {
		latest = variables
		const ids = new Set<string>()
		for (const { id, value } of variables) {
			const previous = tracked.get(id)
			if (ids.has(id) || (previous && previous.source === value)) {
				ids.add(id)
				continue
			}
			ids.add(id)
			if (Stream.isStream(value)) {
				// It shows the value it had until the new stream has one.
				const entry: Tracked = { source: value, current: previous?.current ?? Option.none() }
				tracked.set(id, entry)
				entry.fiber = yield* follow(id, entry, value)
			} else {
				tracked.set(id, { source: value, current: Option.some(value) })
			}
			yield* stopFollowing(previous?.fiber, lifetime)
		}
		for (const [id, { fiber }] of tracked) {
			if (!ids.has(id)) {
				tracked.delete(id)
				yield* stopFollowing(fiber, lifetime)
			}
		}
		const isKnown = variables.length === known.size && variables.every(({ id, name }) => known.get(id) === name)
		if (!isKnown) {
			yield* changed
		}
		yield* show
	}, Effect.uninterruptible)
	return {
		outbox,
		show,
		update,
		offer: Effect.sync(() => {
			offered = latest
			return offered.map(({ id, name }) => [id, { name }] as const)
		}),
		accepted: Effect.sync(() => {
			known = new Map(offered.map(({ id, name }) => [id, name]))
		}),
	}
})
