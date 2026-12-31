import { Effect, Option, Record, Ref, Schema, Stream } from 'effect'
import { ConfigValues, Discovery, sourceChoices, type Source } from '../config.ts'
import { Device } from '../device.ts'
import { CurrentConnection, Domain, Field } from '../module-api/index.ts'

// Always available. Pressing it offline logs that the device is disconnected.
export const discovery = Domain.define({
	name: 'Source discovery',
	variables: Schema.Struct({}),
	actions: { requestSources: { name: 'Request sources', options: Schema.Struct({}) } },
	feedbacks: {},
	presets: () => ({
		requestSources: {
			name: 'Request sources',
			text: 'Request\nsources',
			press: { id: 'requestSources', options: {} },
		},
	}),
	uses: { device: Device },
	handlers: ({ device }) => ({
		actions: { requestSources: () => device.send({ command: 'requestSources' }) },
		feedbacks: {},
	}),
})

// Runs once per connection, because an inventory belongs to the address that sent it.
// The settings can move to another URL while a message from this session is still in flight.
export const saveInventory = Effect.gen(function* () {
	const settings = yield* ConfigValues
	const device = yield* Device
	const { key: url } = yield* CurrentConnection
	const save = (inventory: typeof Discovery.Type) =>
		settings.update((current) =>
			Option.contains(current.url, url) ? { ...current, detected: { url, device: inventory } } : current,
		)
	yield* device.receive(Discovery).pipe(
		Stream.runForEach((inventory) =>
			save(inventory).pipe(Effect.catch((error) => Effect.logWarning(error.message))),
		),
		Effect.forkScoped({ startImmediately: true }),
	)
})

// The router supplies the IDs and names. Renaming an input must not invalidate saved buttons.
function controls(choices: readonly Source[], selected: Ref.Ref<Option.Option<Source['id']>>) {
	const sourceKey = (source: Source): `source_${number}` => `source_${source.id}`
	const byVariable = Record.fromIterableBy(choices, sourceKey)
	const labels = Record.map(byVariable, ({ id }) => Schema.String.annotate({ title: `Source ${id}` }))
	const options = Schema.Struct({
		source: Field.dropdown({ label: 'Source', choices, default: choices[0].id }),
	})
	return Domain.define({
		name: 'Sources',
		variables: Schema.Struct(
			Record.set(labels, 'selectedSource', Schema.String.annotate({ title: 'Selected source' })),
		),
		actions: { selectSource: { name: 'Select source', options } },
		feedbacks: { sourceSelected: { name: 'Source selected', options, style: { bgcolor: 0x2657ad } } },
		presets: (variable) =>
			Record.fromIterableWith(choices, (source) => [
				`select_${source.id}`,
				{
					name: source.label,
					text: variable(sourceKey(source)),
					press: { id: 'selectSource' as const, options: { source: source.id } },
					when: { id: 'sourceSelected' as const, options: { source: source.id } },
				},
			]),
		handlers: ({ api, publish }) => {
			const refresh = Effect.gen(function* () {
				const current = yield* Ref.get(selected)
				const active = choices.find(({ id }) => Option.contains(current, id))
				yield* publish({
					selectedSource: active?.label ?? '',
					...Record.map(byVariable, ({ label }) => label),
				})
				yield* api.checkFeedbacks('sourceSelected')
			})
			const select = Effect.fn('Sources.select')(function* ({ source }: typeof options.Type) {
				const active = choices.find(({ id }) => id === source)
				if (!active || Option.contains(yield* Ref.get(selected), source)) {
					return
				}
				yield* Ref.set(selected, Option.some(source))
				yield* api.setVariableValues({ selectedSource: active.label })
				yield* api.checkFeedbacks('sourceSelected')
			}, Effect.uninterruptible)
			return {
				reactions: [refresh],
				actions: { selectSource: select },
				feedbacks: {
					sourceSelected: ({ source }) => Ref.get(selected).pipe(Effect.map(Option.contains(source))),
				},
			}
		},
	})
}

export const sources = Effect.gen(function* () {
	const choices = yield* ConfigValues.select(sourceChoices)
	const selected = yield* Ref.make(Option.none<Source['id']>())
	const inventory = choices.changes.pipe(
		Stream.tap((items) =>
			Ref.update(
				selected,
				Option.filter((id) => items.some((source) => source.id === id)),
			),
		),
	)
	return yield* Domain.dynamic(inventory, (choices) => (choices.length ? controls(choices, selected) : undefined))
})
