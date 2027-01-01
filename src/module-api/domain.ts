import type { CompanionPresetDefinitions } from '@companion-module/base'
import { Array, Effect, Option, Predicate, Record, Schema, type Scope, Stream } from 'effect'
import type { Action, ActionUse, Feedback, Host, Preset, Value } from './controls.ts'
import {
	CallbackScope,
	DomainRegistry,
	type Definitions,
	type Dynamic,
	type Installed,
	type Reaction,
} from './domain-registry.ts'
import { CreatedVariables, Variables, withLabel, type VariableSchema } from './domain-variables.ts'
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

// Any domain, whatever its controls are.
interface DomainLike {
	readonly name: string
	readonly variables: object | undefined
	readonly install: Effect.Effect<Installed, never, ModuleApi | ModuleContext | Scope.Scope>
}
/** The controls of one topic. Tests can use them directly, without Companion. */
export interface Domain<A extends AnyAction, F extends AnyFeedback, V, X = Reaction> extends DomainLike {
	readonly variables: V & (object | undefined)
	readonly actions: ById<A>
	readonly feedbacks: ById<F>
	readonly reactions: readonly X[]
}
/** A domain, or an Effect that returns one. */
export type Mountable<R> = DomainLike | Effect.Effect<DomainLike | Dynamic<R>, never, DomainServices | R>

interface DomainOptions<A extends AnyAction, F extends AnyFeedback, V, X> {
	readonly variables?: V
	readonly actions?: readonly A[]
	readonly feedbacks?: readonly F[]
	/** They can only use the actions and feedbacks of this domain. */
	readonly presets?: readonly Preset<NoInfer<A>['id'], NoInfer<F>['id']>[]
	readonly reactions?: readonly X[]
	readonly definitions?: Definitions
}

const byId = Effect.fn('Domain.byId')(function* <T extends { readonly id: string }>(kind: string, items: readonly T[]) {
	const result = new Map<string, T>()
	for (const item of items) {
		if (result.has(item.id)) {
			return yield* Effect.die(new Error(`Duplicate ${kind} id "${item.id}"`))
		}
		result.set(item.id, item)
	}
	return Object.fromEntries(result)
})

/**
 * Describes the controls of one topic. A domain that needs services or state is an Effect that returns this.
 */
function make<
	A extends AnyAction = never,
	F extends AnyFeedback = never,
	V extends Variables<VariableSchema> | undefined = undefined,
	X extends Reaction = never,
>(name: string, options: DomainOptions<A, F, V, X>): Domain<A, F, V, X>
function make(
	name: string,
	{
		variables,
		reactions = [],
		definitions,
		presets = [],
		actions = [],
		feedbacks = [],
	}: DomainOptions<AnyAction, AnyFeedback, Variables<VariableSchema> | undefined, Reaction>,
) {
	const install = Effect.gen(function* () {
		const lifetime = yield* Effect.scope
		const api = yield* ModuleApi
		// A domain without variables still has buttons to check.
		const outbox = variables ?? (yield* Variables.make(Schema.Struct({})))
		const host: Host = {
			module: yield* ModuleContext,
			sendChanges: outbox.flush,
			check: (buttonId) => outbox.check(buttonId),
			lifetime,
			callbacks: Option.getOrElse(yield* CallbackScope, () => lifetime),
		}
		const connect = outbox.connect({
			api,
			// An action can outlive its controls. The rebuilt ones own these variables now.
			isOpen: () => !Predicate.isTagged(lifetime.state, 'Closed'),
		})
		// The buttons were following the controls that these replace.
		const [first, ...rest] = feedbacks.map(({ id }) => id)
		const ask = first === undefined ? Effect.void : api.checkFeedbacks(first, ...rest)
		return {
			name,
			definitions,
			// Reactions start in order, so the last ones send all initial values together.
			reactions: [connect, ...reactions, outbox.flush, ask],
			actions: Record.map(yield* byId('action', actions), (control) => control.install(host)),
			feedbacks: Record.map(yield* byId('feedback', feedbacks), (control) => control.install(host)),
			variables: Record.map(variables?.schema.fields ?? {}, (field, id) => ({
				name: Schema.resolveAnnotations(field)?.title ?? id,
			})),
			presets: Effect.fn('Domain.presets')(function* (label: string) {
				const definitions: CompanionPresetDefinitions = {}
				const groups: Record<string, string[]> = {}
				const run = (uses: ActionUse | readonly ActionUse[] = []) =>
					Effect.forEach(Array.ensure(uses), ({ control, options }) =>
						Effect.map(options, (encoded) => ({ actionId: control.id, options: encoded })),
					)
				yield* byId('preset', presets)
				for (const { id, name: title, text, group = name, when = [], ...does } of presets) {
					definitions[id] = {
						type: 'simple',
						name: title,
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
					}
					groups[group] = [...(groups[group] ?? []), id]
				}
				return { definitions, groups }
			}, Effect.orDie),
		}
	})
	return {
		name,
		reactions,
		install,
		actions: Object.fromEntries(actions.map((control) => [control.id, control])),
		feedbacks: Object.fromEntries(feedbacks.map((control) => [control.id, control])),
		variables,
	}
}

// Runs the Effect of a domain, and reports variables that it created without returning them.
const checked = Effect.fn('Domain.build')(function* <T extends DomainLike | Dynamic<unknown>, R>(
	source: Effect.Effect<T, never, R>,
) {
	const created = new Set<object>()
	const entry = yield* source.pipe(Effect.provideService(CreatedVariables, created))
	if ('install' in entry) {
		if (entry.variables) {
			created.delete(entry.variables)
		}
		if (created.size) {
			return yield* Effect.die(
				new Error(
					`Domain "${entry.name}" creates variables but does not return them, so nobody would see them.`,
				),
			)
		}
	}
	return entry
})

type Source<R> = DomainLike | Effect.Effect<DomainLike, never, DomainServices | R>
const install = <R>(source: Source<R>): Effect.Effect<Installed, never, DomainServices | R> =>
	Effect.flatMap(checked(Effect.isEffect(source) ? source : Effect.succeed(source)), (entry) => entry.install)
const isSource = <R>(next: Source<R> | readonly Source<R>[]): next is Source<R> =>
	Effect.isEffect(next) || 'install' in next

const installed = <R>(
	entry: DomainLike | Dynamic<R>,
): Effect.Effect<Installed | Dynamic<R>, never, ModuleApi | ModuleContext | Scope.Scope> =>
	'install' in entry ? entry.install : Effect.succeed(entry)
const mountable = <R>(source: Mountable<R>): Effect.Effect<Installed | Dynamic<R>, never, DomainServices | R> =>
	Effect.isEffect(source) ? Effect.flatMap(checked(source), installed) : source.install

// What a domain asks for. Read from each one, because TypeScript does not combine them by itself.
export type NeedsOf<T> =
	T extends Effect.Effect<infer A, infer _E, infer R> ? R | (A extends Dynamic<infer Q> ? Q : never) : never

/** Registers domains together, and withdraws them when the scope closes. */
export const mount = <R = never>(
	domains: readonly Mountable<R>[],
): Effect.Effect<void, never, DomainServices | DomainRegistry | R> =>
	DomainRegistry.use((registry) => registry.mount(domains.map(mountable)))

export const Domain = {
	make,
	/** Builds domains from the latest snapshot of a stream, such as a discovered list. */
	dynamic: <A, R = never>(
		changes: Stream.Stream<A, never, R>,
		build: (snapshot: A) => Source<R> | readonly Source<R>[] | undefined,
	): Effect.Effect<Dynamic<R>> =>
		Effect.succeed({
			changes: changes.pipe(
				Stream.changes,
				Stream.map((snapshot) =>
					Effect.suspend(() => {
						const next = build(snapshot) ?? []
						return Effect.forEach(isSource(next) ? [next] : next, install)
					}),
				),
			),
		}),
}
