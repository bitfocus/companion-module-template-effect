import type {
	CompanionGraphicsCompositeElementDefinitions,
	CompanionPresetDefinitions,
	CompanionPresetSection,
} from '@companion-module/base'
import { Cause, Context, Deferred, Effect, Equal, Option, Predicate, type Scope, Semaphore } from 'effect'
import type { ModuleContext } from './module-context.ts'
import type { ModuleStatus } from './module-status.ts'
import { ModuleApi, type ActionDefinitions, type FeedbackDefinitions } from './module-api.ts'
import { settle } from './settle.ts'

// Full SDK definitions for result actions, learn hooks, graphics and custom preset layouts.
export interface Definitions {
	readonly actions?: ActionDefinitions
	readonly feedbacks?: FeedbackDefinitions
	readonly compositeElements?: CompanionGraphicsCompositeElementDefinitions
	readonly presets?: (
		label: string,
	) => Effect.Effect<{ sections: CompanionPresetSection[]; definitions: CompanionPresetDefinitions }>
}

export type Reaction = Effect.Effect<
	void,
	{ readonly message: string },
	ModuleApi | ModuleStatus | ModuleContext | Scope.Scope
>

type Entries<T> = readonly (readonly [id: string, definition: T])[]
// What a domain offers at one moment.
interface Offer {
	readonly actions: Entries<ActionDefinitions[string]>
	readonly feedbacks: Entries<FeedbackDefinitions[string]>
	readonly variables: Entries<{ name: string }>
	// Runs once Companion has it, to let go of what the offer before it had.
	readonly accepted: Effect.Effect<void>
}
export interface Installed {
	readonly name: string
	readonly definitions?: Definitions | undefined
	// Some of it follows a stream.
	readonly canChange: boolean
	readonly offer: Effect.Effect<Offer>
	// The groups hold the preset IDs in the order they are shown.
	readonly presets: (label: string) => Effect.Effect<{
		readonly definitions: Entries<CompanionPresetDefinitions[string]>
		readonly groups: Readonly<Record<string, string[]>>
	}>
	readonly reactions: readonly Reaction[]
}
type Services = ModuleApi | ModuleStatus | ModuleContext | Scope.Scope
// Nothing, when it only runs something and adds no controls of its own.
type Source<R> = Effect.Effect<Installed | undefined, never, Services | R>

// A mistake in the code stops the module from starting. One in what a device reports must not take the rest along.
type OnDuplicate = (message: string) => Effect.Effect<void>
const refuse: OnDuplicate = (message) => Effect.die(new Error(message))
const skip: OnDuplicate = (message) => Effect.logError(`${message}. Only the first one is used.`)

// Compile a complete snapshot before replacing any of Companion's definition maps.
const compile = Effect.fn('Domain.compile')(function* (
	installed: readonly Installed[],
	label: string,
	onDuplicate: OnDuplicate,
) {
	const actions: ActionDefinitions = {}
	const feedbacks: FeedbackDefinitions = {}
	const variables: Record<string, { name: string }> = {}
	const composites: NonNullable<Definitions['compositeElements']> = {}
	const names = new Set<string>()
	const accepted: Effect.Effect<void>[] = []
	for (const domain of installed) {
		if (names.has(domain.name)) {
			return yield* Effect.die(new Error(`Duplicate domain name "${domain.name}"`))
		}
		names.add(domain.name)
		const offer = yield* domain.offer
		accepted.push(offer.accepted)
		yield* merge(actions, offer.actions, 'action', onDuplicate)
		yield* merge(feedbacks, offer.feedbacks, 'feedback', onDuplicate)
		yield* merge(variables, offer.variables, 'variable', onDuplicate)
		if (domain.definitions) {
			yield* merge(actions, Object.entries(domain.definitions.actions ?? {}), 'action', onDuplicate)
			yield* merge(feedbacks, Object.entries(domain.definitions.feedbacks ?? {}), 'feedback', onDuplicate)
			const elements = Object.entries(domain.definitions.compositeElements ?? {})
			yield* merge(composites, elements, 'composite element', onDuplicate)
		}
	}
	return {
		actions,
		feedbacks,
		variables,
		composites,
		presets: yield* presets(installed, label, onDuplicate),
		accepted: Effect.all(accepted, { discard: true }),
	}
})

// Definitions must be registered before a reaction can publish its first value.
const startReactions = Effect.fn('Domain.startReactions')(function* (
	domains: readonly Installed[],
	scope: Scope.Scope,
) {
	for (const domain of domains) {
		for (const [index, reaction] of domain.reactions.entries()) {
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

export class DomainRegistry extends Context.Service<
	DomainRegistry,
	{
		readonly mount: <R = never>(group: readonly Source<R>[]) => Effect.Effect<void, never, Services | R>
		// Shows what the domains offer now, when that has changed. Done once Companion has it.
		readonly refresh: Effect.Effect<void>
		readonly refreshLabel: Effect.Effect<void>
	}
>()('companion/DomainRegistry') {
	static readonly make = Effect.gen(function* () {
		const instance = yield* Effect.scope
		const api = yield* ModuleApi
		const lock = yield* Semaphore.make(1)
		type Slots = ReadonlyMap<symbol, Installed>
		let slots: Slots = new Map()
		let lastLabel = Option.none<string>()
		let previousVariables: readonly string[] = []
		let previousComposites: NonNullable<Definitions['compositeElements']> = {}
		const publish = Effect.fn('Domain.publish')(function* (next: Slots, onDuplicate: OnDuplicate) {
			const label = yield* api.label
			const { actions, feedbacks, variables, composites, presets, accepted } = yield* compile(
				[...next.values()],
				label,
				onDuplicate,
			)
			const removed = previousVariables.filter((id) => !Object.hasOwn(variables, id))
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
			previousVariables = Object.keys(variables)
			lastLabel = Option.some(label)
			yield* accepted
		}, Effect.uninterruptible)

		// One change often reaches several domains and dropdowns. They go to Companion together.
		let pending: Deferred.Deferred<void> | undefined
		const refresh = Effect.gen(function* () {
			if (pending) {
				return yield* Deferred.await(pending)
			}
			const done = yield* Deferred.make<void>()
			pending = done
			yield* settle.pipe(
				Effect.andThen(
					Effect.suspend(() => {
						pending = undefined
						return publish(slots, skip)
					}).pipe(Semaphore.withPermit(lock)),
				),
				Effect.catchDefect((cause) => Effect.logError('Failed to apply domain definitions', cause)),
				Effect.ensuring(Deferred.succeed(done, undefined)),
				Effect.forkIn(instance, { startImmediately: true }),
			)
			yield* Deferred.await(done)
		})

		const mount = Effect.fn('Domain.mount')(function* <R = never>(group: readonly Source<R>[]) {
			const lifetime = yield* Effect.scope
			const keys = group.map(() => Symbol('domain'))
			// Register first so reactions and domain resources finish before withdrawal.
			yield* Effect.addFinalizer(() =>
				Effect.gen(function* () {
					const next = new Map(slots)
					for (const key of keys) {
						next.delete(key)
					}
					if (!Predicate.isTagged(instance.state, 'Closed') && next.size !== slots.size) {
						yield* publish(next, skip)
					}
				}).pipe(Semaphore.withPermit(lock)),
			)
			const domains = yield* Effect.all(group)
			const installed = domains.filter((domain) => domain !== undefined)
			if (!installed.length) {
				return
			}
			// Most streams have a value already, so it is there the first time Companion hears about them.
			if (installed.some(({ canChange }) => canChange)) {
				yield* settle
			}
			yield* Effect.gen(function* () {
				const next = new Map(slots)
				domains.forEach((domain, index) => domain && next.set(keys[index], domain))
				yield* publish(next, refuse)
				yield* startReactions(installed, lifetime)
			}).pipe(Semaphore.withPermit(lock))
		})
		const refreshLabel = Effect.gen(function* () {
			if (!slots.size) {
				return
			}
			const label = yield* api.label
			if (!Option.contains(lastLabel, label)) {
				const { sections, definitions } = yield* presets([...slots.values()], label, skip)
				yield* api.setPresetDefinitions(sections, definitions)
				lastLabel = Option.some(label)
			}
		}).pipe(Semaphore.withPermit(lock))
		return DomainRegistry.of({ refresh, refreshLabel, mount })
	})
}

const presets = Effect.fn('Domain.sections')(function* (
	domains: readonly Installed[],
	label: string,
	onDuplicate: OnDuplicate,
) {
	const sections: CompanionPresetSection[] = []
	const definitions: CompanionPresetDefinitions = {}
	for (const domain of domains) {
		if (domain.definitions?.presets) {
			const custom = yield* domain.definitions.presets(label)
			sections.push(...custom.sections)
			yield* merge(definitions, Object.entries(custom.definitions), 'preset', onDuplicate)
		}
		const { definitions: entries, groups } = yield* domain.presets(label)
		if (!entries.length) {
			continue
		}
		sections.push({
			id: domain.name,
			name: domain.name,
			definitions: Object.entries(groups).map(([name, presets]) => ({
				type: 'simple' as const,
				id: name === domain.name ? name : `${domain.name}: ${name}`,
				name,
				presets,
			})),
		})
		yield* merge(definitions, entries, 'preset', onDuplicate)
	}
	return { sections, definitions }
})
const merge = Effect.fn('Domain.merge')(function* <T>(
	target: Record<string, T>,
	entries: Entries<T>,
	kind: string,
	onDuplicate: OnDuplicate,
) {
	for (const [id, value] of entries) {
		if (Object.hasOwn(target, id)) {
			yield* onDuplicate(`Duplicate ${kind} id "${id}"`)
		} else {
			target[id] = value
		}
	}
})
