import { Effect, Option, Record, Schema, Stream, SubscriptionRef } from 'effect'
import { Color } from '../colors.ts'
import { ConfigValues, Discovery, sourceChoices, type Source } from '../config.ts'
import { RemoteSession } from '../remote-session.ts'
import { Action, Domain, Feedback, Field, Preset, Variables } from '../module-api/index.ts'

// Needs a session only when it is pressed. Offline, that logs that the remote is disconnected.
const RequestSources = Action.make('requestSources', {
	name: 'Request sources',
	run: () => RemoteSession.send({ command: 'requestSources' }),
})
export const discovery = Domain.make('Source discovery', {
	actions: [RequestSources],
	presets: [
		Preset.make('requestSources', {
			name: 'Request sources',
			text: 'Request\nsources',
			press: RequestSources.with(),
		}),
	],
})

// Runs once per session, because an inventory belongs to the address that sent it.
// The settings can move to another URL while a message from this session is still in flight.
export const saveInventory = Effect.gen(function* () {
	const session = yield* RemoteSession
	const settings = yield* ConfigValues
	const save = (inventory: typeof Discovery.Type) =>
		settings.update((current) =>
			Option.contains(current.url, session.address)
				? { ...current, detected: { url: session.address, device: inventory } }
				: current,
		)
	return Domain.make('Save inventory', {
		reactions: [
			session
				.receive(Discovery)
				.pipe(
					Stream.runForEach((inventory) =>
						save(inventory).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
					),
				),
		],
	})
})

// The router supplies the IDs and names. Renaming an input must not invalidate saved buttons.
function controls(choices: readonly Source[], selected: SubscriptionRef.SubscriptionRef<Option.Option<Source['id']>>) {
	const sourceKey = (source: Source): `source_${number}` => `source_${source.id}`
	const byVariable = Record.fromIterableBy(choices, sourceKey)
	const labels = Record.map(byVariable, ({ id }) => Schema.String.annotate({ title: `Source ${id}` }))
	const options = Schema.Struct({
		source: Field.dropdown({ label: 'Source', choices, default: choices[0].id }),
	})
	const Labels = Schema.Struct(
		Record.set(labels, 'selectedSource', Schema.String.annotate({ title: 'Selected source' })),
	)
	return Effect.gen(function* () {
		const state = yield* Variables.make(Labels)
		const show = Effect.gen(function* () {
			const current = yield* SubscriptionRef.get(selected)
			const active = choices.find(({ id }) => Option.contains(current, id))
			yield* state.publish({
				selectedSource: active?.label ?? '',
				...Record.map(byVariable, ({ label }) => label),
			})
		})
		const select = Effect.fn('Sources.select')(function* ({ source }: typeof options.Type) {
			if (!Option.contains(yield* SubscriptionRef.get(selected), source)) {
				yield* SubscriptionRef.set(selected, Option.some(source))
				yield* show
			}
		}, Effect.uninterruptible)

		const SelectSource = Action.make('selectSource', { name: 'Select source', options, run: select })
		const SourceSelected = Feedback.make('sourceSelected', {
			name: 'Source selected',
			options,
			style: { bgcolor: Color.blue },
			when: ({ source }) => SubscriptionRef.changes(selected).pipe(Stream.map(Option.contains(source))),
		})

		return Domain.make('Sources', {
			variables: state,
			actions: [SelectSource],
			feedbacks: [SourceSelected],
			presets: choices.map((source) =>
				Preset.make(`select_${source.id}`, {
					name: source.label,
					text: state.text(sourceKey(source)),
					press: SelectSource.with({ source: source.id }),
					when: SourceSelected.with({ source: source.id }),
				}),
			),
			reactions: [show],
		})
	})
}

export const sources = Effect.gen(function* () {
	const choices = yield* ConfigValues.select(sourceChoices)
	const selected = yield* SubscriptionRef.make(Option.none<Source['id']>())
	const inventory = choices.changes.pipe(
		Stream.tap((items) =>
			SubscriptionRef.update(
				selected,
				Option.filter((id) => items.some((source) => source.id === id)),
			),
		),
	)
	return yield* Domain.dynamic(inventory, (choices) => (choices.length ? controls(choices, selected) : undefined))
})
