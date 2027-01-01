import { Effect, Option, Schema, Stream, SubscriptionRef } from 'effect'
import { Action, Domain, Feedback, Field, Preset, Variables } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import { ConfigValues, type InputId, type OutputId } from '../config.ts'
import { Shown, ignoreLock, labelOf, portChoices, portField, step, stepFields } from '../fields.ts'
import { Hub } from '../hub/state.ts'
import { livePorts } from '../ports.ts'
import { Problem } from '../problem.ts'
import { labelText } from './labels.ts'

// What is selected on the buttons.
interface Selected {
	readonly destination?: OutputId | undefined
	// The route that waits for TAKE.
	readonly queued?: { readonly destination: OutputId; readonly source: InputId } | undefined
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
export const selection = Effect.gen(function* () {
	const ports = yield* livePorts
	const { video } = yield* Hub
	const { route } = yield* commands
	const settings = yield* ConfigValues
	const selected = yield* SubscriptionRef.make<Selected>({})
	const state = yield* Variables.make(State)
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
		const { inputs, outputs } = yield* ports.now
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

	const destinations = Stream.map(
		ports.outputs,
		(outputs): readonly { id: OutputId | 'selected'; label: string }[] => [
			{ id: 'selected', label: 'Selected Destination' },
			...portChoices(outputs),
		],
	)
	const Destination = Schema.Struct({ destination: portField('Destination', ports.outputs) })
	const Input = Schema.Struct({ input: portField('Source', ports.inputs) })
	const Output = Schema.Struct({ output: portField('Destination', ports.outputs) })
	const queuedStyle = { bgcolor: Color.red, color: Color.white }
	const clearQueue = change(({ destination }) => ({ destination }))

	const SelectDestination = Action.make('select_destination', {
		name: 'Video: Select destination',
		options: Destination,
		run: ({ destination }) => select(destination),
	})
	const StepDestination = Action.make('select_destination_step', {
		name: 'Video: Step selected destination',
		options: Schema.Struct(stepFields),
		run: Effect.fn('Selection.stepDestination')(function* ({ offset, wrap }) {
			const { outputs } = yield* ports.now
			const { destination } = yield* SubscriptionRef.get(selected)
			yield* select(yield* step(outputs, destination, offset, wrap))
		}),
	})
	const RouteSource = Action.make('route_source', {
		name: 'Video: Route source to selected destination',
		options: Schema.Struct({ source: portField('Source', ports.inputs), ignore_lock: ignoreLock }),
		run: ({ source, ignore_lock }) =>
			Effect.flatMap(requireSelected, (destination) => routeOrQueue(destination, source, ignore_lock)),
	})
	const StepSource = Action.make('route_source_step', {
		name: 'Video: Step source routed to destination',
		options: Schema.Struct({
			destination: Field.dropdown({ label: 'Destination', choices: destinations }),
			...stepFields,
			ignore_lock: ignoreLock,
		}),
		run: Effect.fn('Selection.stepSource')(function* ({ destination: choice, offset, wrap, ignore_lock }) {
			const destination = choice === 'selected' ? yield* requireSelected : choice
			const { queued } = yield* SubscriptionRef.get(selected)
			// Each turn of an encoder continues from the source that already waits.
			const current =
				queued?.destination === destination
					? queued.source
					: Option.getOrUndefined(yield* video.routes.get(destination))
			const { inputs } = yield* ports.now
			yield* routeOrQueue(destination, yield* step(inputs, current, offset, wrap), ignore_lock)
		}),
	})
	const Take = Action.make('take', {
		name: 'Video: Take queued route',
		options: Schema.Struct({ ignore_lock: ignoreLock }),
		run: Effect.fn('Selection.take')(function* ({ ignore_lock }) {
			const { queued } = yield* SubscriptionRef.get(selected)
			yield* clearQueue
			if (queued) {
				yield* route(queued.destination, queued.source, ignore_lock)
			}
		}),
	})
	const Clear = Action.make('clear', { name: 'Video: Clear queued route', run: () => clearQueue })

	const DestinationSelected = Feedback.make('selected_destination', {
		name: 'Video: specified destination is selected',
		options: Output,
		style: { bgcolor: Color.yellow, color: Color.black },
		when: ({ output }) => changes.pipe(Stream.map(({ destination }) => destination === output)),
	})
	const SourceSelected = Feedback.make('selected_source', {
		name: 'Video: Specified source is routed to selected destination',
		options: Input,
		style: { bgcolor: Color.white, color: Color.black },
		when: ({ input }) => routed.pipe(Stream.map(Option.contains(input))),
	})
	const Queued = Feedback.make('take', {
		name: 'Video: If there is a route queued',
		style: queuedStyle,
		when: changes.pipe(Stream.map(({ queued }) => queued !== undefined)),
	})
	const SourceQueued = Feedback.make('take_tally_source', {
		name: 'Video: If the Specified source is queued for a take',
		options: Input,
		style: queuedStyle,
		when: ({ input }) =>
			changes.pipe(
				Stream.map(({ destination, queued }) => queued?.source === input && queued.destination === destination),
			),
	})
	const DestinationQueued = Feedback.make('take_tally_dest', {
		name: 'Video: If the specified destination is queued for a take',
		options: Output,
		style: queuedStyle,
		when: ({ output }) => changes.pipe(Stream.map(({ queued }) => queued?.destination === output)),
	})

	const take = Take.with({ ignore_lock: false })
	const stepSelected = (offset: number) =>
		StepSource.with({ destination: 'selected', offset, wrap: true, ignore_lock: false })

	return Domain.make('Selection', {
		variables: state,
		actions: [SelectDestination, StepDestination, RouteSource, StepSource, Take, Clear],
		feedbacks: [DestinationSelected, SourceSelected, Queued, SourceQueued, DestinationQueued],
		presets: Stream.map(ports.changes, ({ inputs, outputs }) => [
			Preset.make('take', { name: 'Take', group: 'Actions', text: 'Take', press: take, when: Queued.with() }),
			Preset.make('clear', {
				name: 'Clear',
				group: 'Actions',
				text: 'Clear',
				press: Clear.with(),
				when: Queued.with(),
			}),
			Preset.make('encoder_select_destination', {
				name: 'Step selected destination',
				group: 'Rotary encoders',
				text: `Dest\n${state.text('selected_destination')}`,
				rotateLeft: StepDestination.with({ offset: -1, wrap: true }),
				rotateRight: StepDestination.with({ offset: 1, wrap: true }),
			}),
			Preset.make('encoder_route_source', {
				name: 'Step source of selected destination, and press to take it',
				group: 'Rotary encoders',
				text: `Src\n${state.text('selected_source')}`,
				press: take,
				rotateLeft: stepSelected(-1),
				rotateRight: stepSelected(1),
				when: Queued.with(),
			}),
			...outputs.map(({ id, label }) =>
				Preset.make(`select_destination_${id}`, {
					name: `Select ${label}`,
					group: 'Select destination (X)',
					text: labelText.output(id),
					press: SelectDestination.with({ destination: id }),
					when: [DestinationSelected.with({ output: id }), DestinationQueued.with({ output: id })],
				}),
			),
			...inputs.map(({ id, label }) =>
				Preset.make(`route_source_${id}`, {
					name: `Route ${label} to selected destination`,
					group: 'Route source (Y)',
					text: labelText.input(id),
					press: RouteSource.with({ source: id, ignore_lock: false }),
					when: [SourceSelected.with({ input: id }), SourceQueued.with({ input: id })],
				}),
			),
		]),
		// The labels of the ports can change too.
		reactions: [Stream.merge(routed, ports.changes).pipe(Stream.runForEach(() => show))],
	})
})
