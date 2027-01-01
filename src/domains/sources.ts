import { Effect, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { Color } from '../colors.ts'
import { ConfigValues, Discovery, sourceChoices, type SourceId } from '../config.ts'
import { RemoteSession } from '../remote-session.ts'
import { Action, Domain, Feedback, Field, Preset, Variable, Variables } from '../module-api/index.ts'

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

const sourceKey = (id: SourceId) => `source_${id}`

// The remote decides which sources there are, so everything about them follows that list.
export const sources = Effect.gen(function* () {
	const { changes } = yield* ConfigValues.select(sourceChoices)
	const ref = yield* SubscriptionRef.make(Option.none<SourceId>())
	const selected = SubscriptionRef.changes(ref)
	const options = Schema.Struct({ source: Field.dropdown({ label: 'Source', choices: changes }) })

	const SelectSource = Action.make('selectSource', {
		name: 'Select source',
		options,
		run: ({ source }) => SubscriptionRef.set(ref, Option.some(source)),
	})
	const SourceSelected = Feedback.make('sourceSelected', {
		name: 'Source selected',
		options,
		style: { bgcolor: Color.blue },
		when: ({ source }) => selected.pipe(Stream.map(Option.contains(source))),
	})

	return Domain.make('Sources', {
		actions: [SelectSource],
		feedbacks: [SourceSelected],
		variables: Stream.map(changes, (sources) => [
			Variable.make('selectedSource', {
				name: 'Selected source',
				value: selected.pipe(
					Stream.map((selected) => sources.find(({ id }) => Option.contains(selected, id))?.label ?? ''),
				),
			}),
			...sources.map(({ id, label }) => Variable.make(sourceKey(id), { name: `Source ${id}`, value: label })),
		]),
		presets: changes.pipe(
			Stream.map((sources) =>
				sources.map(({ id, label }) =>
					Preset.make(`select_${id}`, {
						name: label,
						text: Variables.text(sourceKey(id)),
						press: SelectSource.with({ source: id }),
						when: SourceSelected.with({ source: id }),
					}),
				),
			),
		),
		reactions: [
			// A source that disappears is not selected when it comes back.
			changes.pipe(
				Stream.runForEach((sources) =>
					SubscriptionRef.update(
						ref,
						Option.filter((selected) => sources.some(({ id }) => id === selected)),
					),
				),
			),
		],
	})
})
