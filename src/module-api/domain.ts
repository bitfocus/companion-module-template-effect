import type { CompanionPresetDefinitions } from '@companion-module/base'
import { Array, Effect, Exit, Predicate, Schema, Scope, Stream } from 'effect'
import type { Action, ActionUse, Feedback, Host, Installable, Preset, Value } from './controls.ts'
import { DomainRegistry, type Definitions, type Installed, type Reaction } from './domain-registry.ts'
import {
	CreatedVariables,
	type Outbox,
	type Variable,
	Variables,
	makeListed,
	withLabel,
	type VariableSchema,
} from './domain-variables.ts'
import { liveChoices } from './fields.ts'
import { type LiveForm, followForm } from './live-form.ts'
import { ModuleApi } from './module-api.ts'
import { ModuleContext } from './module-context.ts'
import type { ModuleStatus } from './module-status.ts'

const presetColors = { text: 0xffffff, background: 0x142338 } as const

type AnyAction = Action<string, unknown>
type AnyFeedback = Feedback<string, unknown> | Value<string, unknown>
// Controls are listed by value, and looked up by their ID.
type ById<T extends { readonly id: string }> = { readonly [C in T as C['id']]: C }

// What every mounted domain can use without asking for it.
export type DomainServices = ModuleApi | ModuleStatus | ModuleContext | Scope.Scope

type Changing<List> = Stream.Stream<List, never, DomainServices>
/** A list, or a stream of lists when it can change while the module runs. */
type Listed<T> = readonly T[] | Changing<readonly T[]>

// Any domain, whatever its controls are.
interface DomainLike {
	readonly name: string
	readonly variables: object | undefined
	// `changed` tells Companion that the domain now offers something else.
	readonly install: (changed: Effect.Effect<void>) => Effect.Effect<Installed, never, DomainServices>
}
/** The controls of one topic. Tests can use them directly, without Companion. */
export interface Domain<A extends AnyAction, F extends AnyFeedback, V, X = Reaction> extends DomainLike {
	readonly variables: V & (object | undefined)
	// Those that come from a stream are not known here.
	readonly actions: ById<A>
	readonly feedbacks: ById<F>
	readonly reactions: readonly X[]
}
/** A domain, or an Effect that returns one. It returns nothing when it only runs something. */
export type Mountable<R> = DomainLike | Effect.Effect<DomainLike | undefined, never, DomainServices | R>

type AnyVariables = Variables<VariableSchema> | Listed<Variable>
interface DomainOptions<
	A extends AnyAction,
	F extends AnyFeedback,
	V,
	X,
	LiveA extends readonly AnyAction[] = readonly never[],
	LiveF extends readonly AnyFeedback[] = readonly never[],
> {
	/** From `Variables.make`, or a list of them with their values. */
	readonly variables?: V
	readonly actions?: readonly A[] | Changing<LiveA>
	readonly feedbacks?: readonly F[] | Changing<LiveF>
	/** They can only use the actions and feedbacks of this domain. */
	readonly presets?: Listed<Preset<NoInfer<A | LiveA[number]>['id'], NoInfer<F | LiveF[number]>['id']>>
	readonly reactions?: readonly X[]
	readonly definitions?: Definitions
}

const isVariables = (value: AnyVariables): value is Variables<VariableSchema> => 'schema' in value

// Keeps the latest list. The first one is often there before the domain is shown.
const followList = Effect.fn('Domain.follow')(function* <T>(
	source: Listed<T>,
	changed: (items: readonly T[]) => Effect.Effect<void, never, DomainServices>,
) {
	if (!Stream.isStream(source)) {
		yield* changed(source)
		return () => source
	}
	let latest: readonly T[] = []
	yield* source.pipe(
		Stream.runForEach((items) => {
			latest = items
			return changed(items)
		}),
		Effect.catchDefect((defect) => Effect.logError('A list of this domain stopped.', defect)),
		Effect.forkScoped({ startImmediately: true }),
	)
	return () => latest
})

interface Entry<Definition> {
	readonly scope: Scope.Closeable
	readonly form: LiveForm
	shown?: { readonly scope: Scope.Closeable; readonly define: () => Definition } | undefined
}
// Controls keep running while they stay in the list, and get new choices without starting again.
const followControls = Effect.fn('Domain.controls')(function* <Definition>(
	source: Listed<Installable<Definition>>,
	host: Omit<Host, 'lifetime'>,
	changed: Effect.Effect<void>,
) {
	const entries = new Map<Installable<Definition>, Entry<Definition>>()
	const prepare = Effect.fn('Domain.prepare')(function* (controls: readonly Installable<Definition>[]) {
		for (const control of controls) {
			if (!entries.has(control)) {
				const scope = yield* Scope.fork(host.callbacks)
				const form = yield* followForm(control.form, changed).pipe(Scope.provide(scope))
				entries.set(control, { scope, form })
			}
		}
	})
	const list = yield* followList(source, (controls) => Effect.andThen(prepare(controls), changed))
	let fresh: string[] = []
	return {
		canChange: Stream.isStream(source) || source.some(({ form }) => liveChoices(form).length > 0),
		offer: Effect.gen(function* () {
			const offered: (readonly [string, Definition])[] = []
			for (const control of list()) {
				const entry = entries.get(control)
				if (!entry?.form.isUsable()) {
					continue
				}
				if (!entry.shown) {
					const lifetime = yield* Scope.fork(entry.scope)
					entry.shown = { scope: lifetime, define: control.install({ ...host, lifetime }, entry.form) }
					fresh.push(control.id)
				}
				offered.push([control.id, entry.shown.define()])
			}
			return offered
		}),
		// Companion no longer knows these, so nobody tells us when their buttons are removed.
		clean: Effect.gen(function* () {
			const current = new Set(list())
			for (const [control, { scope, form, shown }] of entries) {
				if (!current.has(control)) {
					entries.delete(control)
					yield* Scope.close(scope, Exit.void)
				} else if (shown && !form.isUsable()) {
					entries.set(control, { scope, form })
					yield* Scope.close(shown.scope, Exit.void)
				}
			}
		}),
		/** The ones that were not there the last time somebody asked. */
		takeFresh: () => {
			const ids = fresh
			fresh = []
			return ids
		},
	}
})

// Lists that change have to wait for Companion before they can send values for new variables.
const followVariables = Effect.fn('Domain.variables')(function* (
	source: Listed<Variable>,
	changed: Effect.Effect<void>,
) {
	const outbox = yield* makeListed()
	let latest: readonly Variable[] = []
	let offered = latest
	let known = new Map<string, string>()
	const show = Effect.suspend(() => outbox.show(latest.filter(({ id }) => known.has(id))))
	yield* followList(source, (variables) => {
		latest = variables
		const isKnown = variables.length === known.size && variables.every(({ id, name }) => known.get(id) === name)
		return Effect.andThen(isKnown ? Effect.void : changed, show)
	})
	return {
		outbox,
		show,
		offer: Effect.sync(() => {
			offered = latest
			return offered.map(({ id, name }) => [id, { name }] as const)
		}),
		accepted: Effect.sync(() => {
			known = new Map(offered.map(({ id, name }) => [id, name]))
		}),
	}
})

// Variables with a schema never change, except for their values.
const fixedVariables = (variables: Variables<VariableSchema>) => ({
	outbox: variables,
	show: Effect.void,
	offer: Effect.sync(() =>
		Object.entries(variables.schema.fields).map(
			([id, field]) => [id, { name: Schema.resolveAnnotations(field)?.title ?? id }] as const,
		),
	),
	accepted: Effect.void,
})

const makePresets = Effect.fn('Domain.presets')(function* (domain: string, presets: readonly Preset[], label: string) {
	const definitions: (readonly [string, CompanionPresetDefinitions[string]])[] = []
	const groups: Record<string, string[]> = {}
	const run = (uses: ActionUse | readonly ActionUse[] = []) =>
		Effect.forEach(Array.ensure(uses), ({ control, options }) =>
			Effect.map(options, (encoded) => ({ actionId: control.id, options: encoded })),
		)
	for (const { id, name, text, group = domain, when = [], ...does } of presets) {
		definitions.push([
			id,
			{
				type: 'simple',
				name,
				style: {
					text: withLabel(text, label),
					size: 'auto',
					color: presetColors.text,
					bgcolor: presetColors.background,
					show_topbar: false,
				},
				steps: [
					{
						down: yield* run(does.press),
						up: yield* run(does.release),
						// Companion treats a button that has these as an encoder.
						...(does.rotateLeft && { rotate_left: yield* run(does.rotateLeft) }),
						...(does.rotateRight && { rotate_right: yield* run(does.rotateRight) }),
					},
				],
				feedbacks: yield* Effect.forEach(Array.ensure(when), ({ control, options, style }) =>
					Effect.map(options, (encoded) => ({ feedbackId: control.id, options: encoded, style })),
				),
			},
		])
		groups[group] = [...(groups[group] ?? []), id]
	}
	return { definitions, groups }
}, Effect.orDie)

/**
 * Describes the controls of one topic. A domain that needs services or state is an Effect that returns this.
 * Actions, feedbacks, variables and presets can each be a stream, when the device decides which ones exist.
 */
function make<
	A extends AnyAction = never,
	F extends AnyFeedback = never,
	V extends AnyVariables | undefined = undefined,
	X extends Reaction = never,
	LiveA extends readonly AnyAction[] = readonly never[],
	LiveF extends readonly AnyFeedback[] = readonly never[],
>(name: string, options: DomainOptions<A, F, V, X, LiveA, LiveF>): Domain<A, F, V, X>
function make(
	name: string,
	{
		variables,
		reactions = [],
		definitions,
		presets = [],
		actions = [],
		feedbacks = [],
	}: DomainOptions<
		AnyAction,
		AnyFeedback,
		AnyVariables | undefined,
		Reaction,
		readonly AnyAction[],
		readonly AnyFeedback[]
	>,
) {
	const install = Effect.fn('Domain.install')(function* (refresh: Effect.Effect<void>) {
		const lifetime = yield* Effect.scope
		const api = yield* ModuleApi
		let isOffered = false
		let isRunning = false
		const changed = Effect.suspend(() => (isOffered ? refresh : Effect.void))
		// A domain without variables still has buttons to check.
		const values =
			variables && !isVariables(variables)
				? yield* followVariables(variables, changed)
				: fixedVariables(variables ?? (yield* Variables.make(Schema.Struct({}))))
		const outbox: Outbox = values.outbox
		const host = {
			module: yield* ModuleContext,
			sendChanges: outbox.flush,
			check: outbox.check,
			callbacks: lifetime,
		}
		const acting = yield* followControls(actions, host, changed)
		const showing = yield* followControls(feedbacks, host, changed)
		const ready = yield* followList(presets, () => changed)
		// Companion asks by itself only about buttons it has not seen before.
		const ask = Effect.suspend(() => {
			const [first, ...rest] = showing.takeFresh()
			return first === undefined ? Effect.void : api.checkFeedbacks(first, ...rest)
		})
		const start = Effect.suspend(() => {
			isRunning = true
			return ask
		})
		const connect = outbox.connect({ api, isOpen: () => !Predicate.isTagged(lifetime.state, 'Closed') })
		return {
			name,
			definitions,
			canChange: acting.canChange || showing.canChange || Stream.isStream(presets) || Stream.isStream(variables),
			offer: Effect.gen(function* () {
				isOffered = true
				return {
					actions: yield* acting.offer,
					feedbacks: yield* showing.offer,
					variables: yield* values.offer,
					accepted: Effect.gen(function* () {
						yield* values.accepted
						yield* acting.clean
						yield* showing.clean
						if (isRunning) {
							yield* ask
						}
					}),
				}
			}),
			// Reactions start in order, so the last ones send all initial values together.
			reactions: [connect, ...reactions, values.show, outbox.flush, start],
			presets: (label: string) => makePresets(name, ready(), label),
		}
	})
	const byId = <T extends { readonly id: string }>(controls: Listed<T>) =>
		Object.fromEntries(Stream.isStream(controls) ? [] : controls.map((control) => [control.id, control]))
	return { name, reactions, install, variables, actions: byId(actions), feedbacks: byId(feedbacks) }
}

// Runs the Effect of a domain, and reports variables that it created without returning them.
const checked = Effect.fn('Domain.build')(function* <R>(source: Effect.Effect<DomainLike | undefined, never, R>) {
	const created = new Set<object>()
	const domain = yield* source.pipe(Effect.provideService(CreatedVariables, created))
	if (domain) {
		if (domain.variables) {
			created.delete(domain.variables)
		}
		if (created.size) {
			return yield* Effect.die(
				new Error(
					`Domain "${domain.name}" creates variables but does not return them, so nobody would see them.`,
				),
			)
		}
	}
	return domain
})

// What a domain asks for. Read from each one, because TypeScript does not combine them by itself.
export type NeedsOf<T> = T extends Effect.Effect<infer _A, infer _E, infer R> ? R : never

/** Registers domains together, and withdraws them when the scope closes. */
export const mount = <R = never>(
	domains: readonly Mountable<R>[],
): Effect.Effect<void, never, DomainServices | DomainRegistry | R> =>
	DomainRegistry.use((registry) =>
		registry.mount<R>(
			domains.map((source) =>
				Effect.flatMap(
					checked(Effect.isEffect(source) ? source : Effect.succeed(source)),
					(domain) => domain?.install(registry.refresh) ?? Effect.undefined,
				),
			),
		),
	)

export const Domain = { make }
