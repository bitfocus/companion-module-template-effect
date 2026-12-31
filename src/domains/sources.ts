import { Effect, Option, Ref, Schema, Stream } from 'effect'
import type { Source } from '../config.ts'
import { Device } from '../device.ts'
import { Domain, Field } from '../module-api/index.ts'

// Available as soon as the device connects, even before the first inventory.
export const discovery = Domain.define({
	name: 'Source discovery',
	variables: Schema.Struct({}),
	actions: { requestSources: { name: 'Request sources', options: Schema.Struct({}) } },
	feedbacks: {},
	handlers: Effect.fn('Discovery.handlers')(function* () {
		const device = yield* Device
		return { actions: { requestSources: () => device.requestSources }, feedbacks: {} }
	}),
})

// The router supplies the IDs and names. Renaming an input must not invalidate saved buttons.
function controls(choices: readonly Source[], selected: Ref.Ref<Option.Option<Source['id']>>) {
	const options = Schema.Struct({
		source: Field.dropdown({ label: 'Source', choices, default: choices[0].id }),
	})
	return Domain.define({
		name: 'Sources',
		variables: Schema.Struct({
			selectedSource: Schema.String.annotate({ title: 'Selected source' }),
			...Object.fromEntries(
				choices.map(({ id }) => [`source_${id}`, Schema.String.annotate({ title: `Source ${id}` })]),
			),
		}),
		actions: { selectSource: { name: 'Select source', options } },
		feedbacks: { sourceSelected: { name: 'Source selected', options, style: { bgcolor: 0x2657ad } } },
		presets: () =>
			Object.fromEntries(
				choices.map(({ id, label }) => [
					`select_${id}`,
					{
						name: label,
						text: label,
						press: { id: 'selectSource' as const, options: { source: id } },
						when: { id: 'sourceSelected' as const, options: { source: id } },
					},
				]),
			),
		handlers: ({ api, publish }) => {
			const refresh = Effect.gen(function* () {
				const current = yield* Ref.get(selected)
				const active = choices.find(({ id }) => Option.contains(current, id))
				yield* publish({
					selectedSource: active?.label ?? '',
					...Object.fromEntries(choices.map(({ id, label }) => [`source_${id}`, label])),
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
			return Effect.succeed({
				reactions: [refresh],
				actions: { selectSource: select },
				feedbacks: {
					sourceSelected: ({ source }) => Ref.get(selected).pipe(Effect.map(Option.contains(source))),
				},
			})
		},
	})
}

export const sources = Effect.gen(function* () {
	const device = yield* Device
	const selected = yield* Ref.make(Option.none<Source['id']>())
	const inventory = device.sources.pipe(
		Stream.tap((items) =>
			Ref.update(
				selected,
				Option.filter((id) => items.some((source) => source.id === id)),
			),
		),
	)
	return yield* Domain.dynamic(inventory, (choices) => (choices.length ? controls(choices, selected) : undefined))
})
