import type {
	CompanionGraphicsCompositeElementDefinitions,
	CompanionPresetDefinitions,
	CompanionPresetSection,
} from '@companion-module/base'
import { Cause, Context, Effect, Equal, Exit, Layer, Option, Predicate, Scope, Semaphore, Stream } from 'effect'
import type { ModuleStatus } from './module-status.ts'
import { ModuleApi, type ActionDefinitions, type FeedbackDefinitions } from './module-api.ts'

// Full SDK definitions for result actions, learn hooks, graphics and custom preset layouts.
export interface Definitions {
	readonly actions?: ActionDefinitions
	readonly feedbacks?: FeedbackDefinitions
	readonly compositeElements?: CompanionGraphicsCompositeElementDefinitions
	readonly presets?: (
		label: string,
	) => Effect.Effect<{ sections: CompanionPresetSection[]; definitions: CompanionPresetDefinitions }>
}

// Running callbacks belong to the mounted domain, so rebuilding its controls does not cancel them.
export const CallbackScope = Context.Reference<Option.Option<Scope.Scope>>('companion/CallbackScope', {
	defaultValue: () => Option.none(),
})

export type Reaction = Effect.Effect<void, { readonly message: string }, ModuleApi | ModuleStatus | Scope.Scope>

export interface Installed {
	readonly name: string
	readonly actions: ActionDefinitions
	readonly definitions?: Definitions
	readonly feedbacks: FeedbackDefinitions
	readonly variables: Record<string, { name: string }>
	readonly presets: (label: string) => Effect.Effect<CompanionPresetDefinitions>
	readonly reactions?: readonly Reaction[]
}
type Build<R> = Effect.Effect<Installed, never, ModuleApi | ModuleStatus | Scope.Scope | R>
type BuildSnapshot<R> = Effect.Effect<readonly Installed[], never, ModuleApi | ModuleStatus | Scope.Scope | R>
export interface Dynamic<R> {
	readonly changes: Stream.Stream<BuildSnapshot<R>, never, R>
}
export type Domain<R = never> = Effect.Effect<Installed | Dynamic<R>, never, ModuleApi | ModuleStatus | Scope.Scope | R>

// Compile a complete snapshot before replacing any of Companion's definition maps.
const compile = Effect.fn('Domain.compile')(function* (installed: readonly Installed[], label: string) {
	const actions: Installed['actions'] = {}
	const feedbacks: Installed['feedbacks'] = {}
	const variables: Installed['variables'] = {}
	const composites: NonNullable<Definitions['compositeElements']> = {}
	const names = new Set<string>()
	for (const domain of installed) {
		if (names.has(domain.name)) {
			return yield* Effect.die(new Error(`Duplicate domain name "${domain.name}"`))
		}
		names.add(domain.name)
		yield* mergeDefinitions(actions, domain.actions, 'action')
		yield* mergeDefinitions(feedbacks, domain.feedbacks, 'feedback')
		yield* mergeDefinitions(variables, domain.variables, 'variable')
		if (domain.definitions) {
			yield* mergeDefinitions(actions, domain.definitions.actions ?? {}, 'action')
			yield* mergeDefinitions(feedbacks, domain.definitions.feedbacks ?? {}, 'feedback')
			yield* mergeDefinitions(composites, domain.definitions.compositeElements ?? {}, 'composite element')
		}
	}

	return { actions, feedbacks, variables, composites, presets: yield* presets(installed, label) }
})

// Definitions must be registered before a reaction can publish its first value.
const startReactions = Effect.fn('Domain.startReactions')(function* (
	domains: readonly Installed[],
	scope: Scope.Scope,
) {
	for (const domain of domains) {
		for (const [index, reaction] of (domain.reactions ?? []).entries()) {
			yield* reaction.pipe(
				Effect.scoped,
				Effect.catchCause((cause) =>
					Cause.hasInterruptsOnly(cause) ? Effect.void : Effect.logError('Domain reaction stopped', cause),
				),
				Effect.annotateLogs({ domain: domain.name, reaction: index }),
				Effect.interruptible,
				Effect.forkIn(scope, { startImmediately: true }),
			)
		}
	}
})

export function dynamic<A, R = never>(
	changes: Stream.Stream<A, never, R>,
	build: (snapshot: A) => Build<R> | readonly Build<R>[] | undefined,
): Effect.Effect<Dynamic<R>> {
	return Effect.succeed({
		changes: changes.pipe(
			Stream.changes,
			Stream.map((value) =>
				Effect.suspend(() => {
					const next = build(value)
					return Effect.all(Effect.isEffect(next) ? [next] : (next ?? []))
				}),
			),
		),
	})
}

export class DomainRegistry extends Context.Service<
	DomainRegistry,
	{
		readonly mount: <R = never>(
			group: readonly Domain<R>[],
		) => Effect.Effect<void, never, ModuleApi | ModuleStatus | Scope.Scope | R>
		readonly refreshLabel: Effect.Effect<void>
	}
>()('companion/DomainRegistry') {
	static readonly make = Effect.gen(function* () {
		const instance = yield* Effect.scope
		const api = yield* ModuleApi
		const lock = yield* Semaphore.make(1)
		type Slots = Map<symbol, readonly Installed[]>
		const all = (slots: Slots) => Array.from(slots.values()).flat()
		let slots: Slots = new Map()
		let lastLabel = Option.none<string>()
		let previousComposites: NonNullable<Definitions['compositeElements']> = {}
		const publish = Effect.fn('Domain.publish')(function* (next: Slots, retire?: Scope.Closeable) {
			const label = yield* api.label
			const { actions, feedbacks, variables, composites, presets } = yield* compile(all(next), label)
			if (retire) {
				yield* Scope.close(retire, Exit.void)
			}
			const removed = all(slots)
				.flatMap((domain) => Object.keys(domain.variables))
				.filter((id) => !Object.hasOwn(variables, id))
			if (removed.length) {
				yield* api.setVariableValues(Object.fromEntries(removed.map((id) => [id, undefined])))
			}
			if (!Equal.equals(composites, previousComposites)) {
				yield* api.setCompositeElementDefinitions(composites)
				previousComposites = composites
			}
			yield* api.setVariableDefinitions(variables)
			yield* api.setActionDefinitions(actions)
			yield* api.setFeedbackDefinitions(feedbacks)
			yield* api.setPresetDefinitions(presets.sections, presets.definitions)
			slots = next
			lastLabel = Option.some(label)
		}, Effect.uninterruptible)

		const mount = Effect.fn('Domain.mount')(function* <Services = never>(group: readonly Domain<Services>[]) {
			const lifetime = yield* Effect.scope
			const keys = group.map(() => Symbol('domain'))
			// Register first so watchers, reactions and domain resources finish before withdrawal.
			yield* Effect.addFinalizer(() =>
				Effect.gen(function* () {
					const next = new Map(slots)
					for (const key of keys) {
						next.delete(key)
					}
					if (!Predicate.isTagged(instance.state, 'Closed') && next.size !== slots.size) {
						yield* publish(next)
					}
				}).pipe(Semaphore.withPermit(lock)),
			)
			const entries = yield* Effect.all(group)
			yield* Effect.gen(function* () {
				const next = new Map(slots)
				const initial: Installed[] = []
				for (const [index, entry] of entries.entries()) {
					if (!('changes' in entry)) {
						next.set(keys[index], [entry])
						initial.push(entry)
					}
				}
				if (initial.length) {
					yield* publish(next)
					yield* startReactions(initial, lifetime)
				}
			}).pipe(Semaphore.withPermit(lock))

			for (const [index, entry] of entries.entries()) {
				if (!('changes' in entry)) {
					continue
				}
				const key = keys[index]
				let active: Scope.Closeable | undefined
				const commit = Effect.fn('Domain.commit')(function* (
					next: readonly Installed[],
					scope: Scope.Closeable,
				) {
					if (!next.length && !slots.has(key)) {
						yield* Scope.close(scope, Exit.void)
						return
					}
					const candidate = new Map(slots)
					if (next.length) {
						candidate.set(key, next)
					} else {
						candidate.delete(key)
					}
					yield* publish(candidate, active)
					active = scope
					yield* startReactions(next, scope)
				}, Semaphore.withPermit(lock))
				// Each stream builds in order. Only the merge and replacement need the shared lock.
				const update = Effect.fn('Domain.update')(function* (build: BuildSnapshot<Services>) {
					const scope = yield* Scope.fork(lifetime)
					yield* build.pipe(
						Scope.provide(scope),
						Effect.provideService(CallbackScope, Option.some(lifetime)),
						Effect.flatMap((next) => commit(next, scope)),
						Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
					)
				})
				yield* entry.changes.pipe(
					Stream.runForEach((next) =>
						update(next).pipe(
							Effect.catchDefect((cause) => Effect.logError('Failed to apply domain definitions', cause)),
						),
					),
					Effect.tapDefect((cause) => Effect.logError('Domain refresh stopped', cause)),
					Effect.forkScoped({ startImmediately: true }),
				)
			}
		})
		const refreshLabel = Effect.gen(function* () {
			if (!slots.size) {
				return
			}
			const label = yield* api.label
			if (!Option.contains(lastLabel, label)) {
				const { sections, definitions } = yield* presets(all(slots), label)
				yield* api.setPresetDefinitions(sections, definitions)
				lastLabel = Option.some(label)
			}
		}).pipe(Semaphore.withPermit(lock))
		return DomainRegistry.of({ refreshLabel, mount })
	})
	static readonly layer = Layer.effect(this, this.make)
}

const presets = Effect.fn('Domain.sections')(function* (domains: readonly Installed[], label: string) {
	const sections: CompanionPresetSection[] = []
	const definitions: CompanionPresetDefinitions = {}
	for (const domain of domains) {
		if (domain.definitions?.presets) {
			const custom = yield* domain.definitions.presets(label)
			sections.push(...custom.sections)
			yield* mergeDefinitions(definitions, custom.definitions, 'preset')
		}
		const entries = yield* domain.presets(label)
		const ids = Object.keys(entries)
		if (!ids.length) {
			continue
		}
		sections.push({
			id: domain.name,
			name: domain.name,
			definitions: [
				{
					type: 'simple',
					id: domain.name,
					name: domain.name,
					presets: ids,
				},
			],
		})
		yield* mergeDefinitions(definitions, entries, 'preset')
	}
	return { sections, definitions }
})
const mergeDefinitions = Effect.fn('Domain.merge')(function* <T>(
	target: Record<string, T>,
	entries: Record<string, T>,
	kind: string,
) {
	for (const [id, value] of Object.entries(entries)) {
		if (Object.hasOwn(target, id)) {
			return yield* Effect.die(new Error(`Duplicate ${kind} id "${id}"`))
		}
		target[id] = value
	}
})
