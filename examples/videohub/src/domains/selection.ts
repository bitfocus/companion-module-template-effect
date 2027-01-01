import { Context, Effect, Option, Record, Schema, Stream, SubscriptionRef } from 'effect'
import { Field, action, domain, feedback, variables } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import { ConfigValues, type InputId, type OutputId, type Ports } from '../config.ts'
import { Shown, ignoreLock, labelOf, portField, step, stepFields } from '../fields.ts'
import { Hub } from '../hub/state.ts'
import { Problem } from '../problem.ts'
import { labelText } from './labels.ts'

interface Selected {
	readonly destination?: OutputId | undefined
	// The route that waits for TAKE.
	readonly queued?: { readonly destination: OutputId; readonly source: InputId } | undefined
}

/** What is selected on the buttons. It outlives the controls, which are rebuilt when a label changes. */
export class Selection extends Context.Service<Selection, SubscriptionRef.SubscriptionRef<Selected>>()(
	'videohub/Selection',
) {
	static readonly make = SubscriptionRef.make<Selected>({})
}

const State = Schema.Struct({
	selected_destination: Shown.annotate({ title: 'Label of selected destination' }),
	selected_destination_id: Shown.annotate({ title: 'Id of selected destination' }),
	selected_source: Shown.annotate({ title: 'Label of input routed to selected destination' }),
	selected_source_id: Shown.annotate({ title: 'Id of input routed to selected destination' }),
	selected_queued_source: Shown.annotate({ title: 'Label of queued source' }),
	selected_queued_source_id: Shown.annotate({ title: 'Id of queued source' }),
})

// Select a destination first, and then a source for it. This is how a router panel works.
export const selection = Effect.fn('Selection')(function* (ports: Ports) {
	const { inputs, outputs } = ports
	const { video } = yield* Hub
	const { route } = yield* commands(ports)
	const settings = yield* ConfigValues
	const selected = yield* Selection
	const state = yield* variables(State)
	const changes = SubscriptionRef.changes(selected)
	// The source on the selected destination. It moves along when another one is selected.
	const routed = changes.pipe(
		Stream.map(({ destination }) => destination),
		Stream.changes,
		Stream.switchMap((destination) =>
			destination ? video.routes.follow(destination) : Stream.make(Option.none<InputId>()),
		),
	)

	const show = Effect.gen(function* () {
		const { destination, queued } = yield* SubscriptionRef.get(selected)
		const source = destination && Option.getOrUndefined(yield* video.routes.get(destination))
		yield* state.publish({
			selected_destination: labelOf(outputs, destination),
			selected_destination_id: destination ?? '?',
			selected_source: labelOf(inputs, source),
			selected_source_id: source ?? '?',
			selected_queued_source: labelOf(inputs, queued?.source),
			selected_queued_source_id: queued?.source ?? '?',
		})
	})
	const change = (next: (current: Selected) => Selected) =>
		Effect.andThen(SubscriptionRef.update(selected, next), show)

	// A route that waits moves along to the destination that is selected now.
	const select = (destination: OutputId) =>
		change(({ queued }) => ({ destination, queued: queued && { ...queued, destination } }))
	const requireSelected = Effect.flatMap(SubscriptionRef.get(selected), ({ destination }) =>
		destination ? Effect.succeed(destination) : new Problem({ message: 'Select a destination first.' }),
	)
	const routeOrQueue = Effect.fn('Selection.route')(function* (
		destination: OutputId,
		source: InputId,
		ignoreLock: boolean,
	) {
		const waits = Option.exists(yield* settings.get, ({ take }) => take)
		yield* waits
			? change((current) => ({ ...current, queued: { destination, source } }))
			: route(destination, source, ignoreLock)
	})

	const destinations: readonly { id: OutputId | 'selected'; label: string }[] = outputs.map(({ id, label }) => ({
		id,
		label: `${id}: ${label}`,
	}))
	const DestinationOption = Schema.Struct({ destination: portField('Destination', outputs) })
	const Input = Schema.Struct({ input: portField('Source', inputs) })
	const Output = Schema.Struct({ output: portField('Destination', outputs) })
	const stepSelected = (offset: number) =>
		({ destination: 'selected', offset, wrap: true, ignore_lock: false }) as const
	const queuedStyle = { bgcolor: Color.red, color: Color.white }

	return domain({
		name: 'Selection',
		variables: state,
		actions: {
			select_destination: action({
				name: 'Video: Select destination',
				options: DestinationOption,
				run: ({ destination }) => select(destination),
			}),
			select_destination_step: action({
				name: 'Video: Step selected destination',
				options: Schema.Struct(stepFields),
				run: ({ offset, wrap }) =>
					Effect.flatMap(SubscriptionRef.get(selected), ({ destination }) =>
						select(step(outputs, destination, offset, wrap)),
					),
			}),
			route_source: action({
				name: 'Video: Route source to selected destination',
				options: Schema.Struct({ source: portField('Source', inputs), ignore_lock: ignoreLock }),
				run: ({ source, ignore_lock }) =>
					Effect.flatMap(requireSelected, (destination) => routeOrQueue(destination, source, ignore_lock)),
			}),
			route_source_step: action({
				name: 'Video: Step source routed to destination',
				options: Schema.Struct({
					destination: Field.dropdown({
						label: 'Destination',
						choices: [{ id: 'selected', label: 'Selected Destination' }, ...destinations],
						default: 'selected',
					}),
					...stepFields,
					ignore_lock: ignoreLock,
				}),
				run: Effect.fn('Selection.step')(function* ({ destination: choice, offset, wrap, ignore_lock }) {
					const destination = choice === 'selected' ? yield* requireSelected : choice
					const { queued } = yield* SubscriptionRef.get(selected)
					// Each turn of an encoder continues from the source that already waits.
					const current =
						queued?.destination === destination
							? queued.source
							: Option.getOrUndefined(yield* video.routes.get(destination))
					yield* routeOrQueue(destination, step(inputs, current, offset, wrap), ignore_lock)
				}),
			}),
			take: action({
				name: 'Video: Take queued route',
				options: Schema.Struct({ ignore_lock: ignoreLock }),
				run: Effect.fn('Selection.take')(function* ({ ignore_lock }) {
					const { queued } = yield* SubscriptionRef.get(selected)
					yield* change(({ destination }) => ({ destination }))
					if (queued) {
						yield* route(queued.destination, queued.source, ignore_lock)
					}
				}),
			}),
			clear: action({
				name: 'Video: Clear queued route',
				run: () => change(({ destination }) => ({ destination })),
			}),
		},
		feedbacks: {
			selected_destination: feedback({
				name: 'Video: specified destination is selected',
				options: Output,
				style: { bgcolor: Color.yellow, color: Color.black },
				when: ({ output }) => changes.pipe(Stream.map(({ destination }) => destination === output)),
			}),
			selected_source: feedback({
				name: 'Video: Specified source is routed to selected destination',
				options: Input,
				style: { bgcolor: Color.white, color: Color.black },
				when: ({ input }) => routed.pipe(Stream.map(Option.contains(input))),
			}),
			take: feedback({
				name: 'Video: If there is a route queued',
				style: queuedStyle,
				when: changes.pipe(Stream.map(({ queued }) => queued !== undefined)),
			}),
			take_tally_source: feedback({
				name: 'Video: If the Specified source is queued for a take',
				options: Input,
				style: queuedStyle,
				when: ({ input }) =>
					changes.pipe(
						Stream.map(
							({ destination, queued }) => queued?.source === input && queued.destination === destination,
						),
					),
			}),
			take_tally_dest: feedback({
				name: 'Video: If the specified destination is queued for a take',
				options: Output,
				style: queuedStyle,
				when: ({ output }) => changes.pipe(Stream.map(({ queued }) => queued?.destination === output)),
			}),
		},
		presets: {
			take: {
				name: 'Take',
				group: 'Actions',
				text: 'Take',
				press: { id: 'take', options: { ignore_lock: false } },
				when: { id: 'take' },
			},
			clear: { name: 'Clear', group: 'Actions', text: 'Clear', press: { id: 'clear' }, when: { id: 'take' } },
			encoder_select_destination: {
				name: 'Step selected destination',
				group: 'Rotary encoders',
				text: `Dest\n${state.text('selected_destination')}`,
				rotateLeft: { id: 'select_destination_step', options: { offset: -1, wrap: true } },
				rotateRight: { id: 'select_destination_step', options: { offset: 1, wrap: true } },
			},
			encoder_route_source: {
				name: 'Step source of selected destination, and press to take it',
				group: 'Rotary encoders',
				text: `Src\n${state.text('selected_source')}`,
				press: { id: 'take', options: { ignore_lock: false } },
				rotateLeft: { id: 'route_source_step', options: stepSelected(-1) },
				rotateRight: { id: 'route_source_step', options: stepSelected(1) },
				when: { id: 'take' },
			},
			...Record.fromIterableWith(outputs, ({ id, label }) => [
				`select_destination_${id}`,
				{
					name: `Select ${label}`,
					group: 'Select destination (X)',
					text: labelText.output(id),
					press: { id: 'select_destination' as const, options: { destination: id } },
					when: [
						{ id: 'selected_destination' as const, options: { output: id } },
						{ id: 'take_tally_dest' as const, options: { output: id } },
					],
				},
			]),
			...Record.fromIterableWith(inputs, ({ id, label }) => [
				`route_source_${id}`,
				{
					name: `Route ${label} to selected destination`,
					group: 'Route source (Y)',
					text: labelText.input(id),
					press: { id: 'route_source' as const, options: { source: id, ignore_lock: false } },
					when: [
						{ id: 'selected_source' as const, options: { input: id } },
						{ id: 'take_tally_source' as const, options: { input: id } },
					],
				},
			]),
		},
		reactions: [routed.pipe(Stream.runForEach(() => show))],
	})
})
