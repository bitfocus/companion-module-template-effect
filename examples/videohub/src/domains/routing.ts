import { Effect, Option, Schema, Stream } from 'effect'
import { Action, Domain, Feedback, Preset, Variable } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import type { InputId, OutputId } from '../config.ts'
import { ignoreLock, labelOf, portField } from '../fields.ts'
import { Hub } from '../hub/state.ts'
import { type Port, livePorts } from '../ports.ts'
import { Problem } from '../problem.ts'
import { labelText } from './labels.ts'

const presetPorts = 40

// Routes one named source to one named destination.
export const routing = Effect.gen(function* () {
	const ports = yield* livePorts
	const { video } = yield* Hub
	const { route, routePrevious } = yield* commands
	const destination = portField('Destination', ports.outputs)

	const Route = Action.make('route', {
		name: 'Video: Route source to destination',
		options: Schema.Struct({ source: portField('Source', ports.inputs), destination, ignore_lock: ignoreLock }),
		run: ({ source, destination, ignore_lock }) => route(destination, source, ignore_lock),
	})
	const RouteRouted = Action.make('route_routed', {
		name: 'Video: Route source to destination, based on another destination',
		options: Schema.Struct({
			source_routed_to_destination: portField('Destination to take routed source from', ports.outputs),
			destination,
			ignore_lock: ignoreLock,
		}),
		run: Effect.fn('Routing.copy')(function* ({ source_routed_to_destination: other, destination, ignore_lock }) {
			const source = yield* video.routes.get(other)
			if (Option.isNone(source)) {
				return yield* new Problem({ message: `The source on destination ${other} is not known.` })
			}
			yield* route(destination, source.value, ignore_lock)
		}),
	})
	const RouteToPrevious = Action.make('route_to_previous', {
		name: 'Video: Return to previous route',
		options: Schema.Struct({ destination, ignore_lock: ignoreLock }),
		run: ({ destination, ignore_lock }) => routePrevious(destination, ignore_lock),
	})
	const Routed = Feedback.make('input_bg', {
		name: 'Video: Destination has specific source routed',
		options: Schema.Struct({ input: portField('Source', ports.inputs), output: destination }),
		style: { bgcolor: Color.yellow, color: Color.black },
		when: ({ input, output }) => video.routes.follow(output).pipe(Stream.map(Option.contains(input))),
	})

	const routePresets = (output: Port<OutputId>, input: Port<InputId>) => {
		const name = `${input.label} to ${output.label}`
		const preset = {
			text: labelText.input(input.id),
			press: Route.with({ source: input.id, destination: output.id, ignore_lock: false }),
			when: Routed.with({ input: input.id, output: output.id }),
		}
		return [
			Preset.make(`route_${output.id}_${input.id}`, {
				...preset,
				name,
				group: `To ${output.id}: ${output.label}`,
			}),
			Preset.make(`route_momentary_${output.id}_${input.id}`, {
				...preset,
				name: `${name} while pressed`,
				group: `To ${output.id}: ${output.label}, while pressed`,
				release: RouteToPrevious.with({ destination: output.id, ignore_lock: false }),
			}),
		]
	}

	return Domain.make('Routing', {
		variables: Stream.map(ports.changes, ({ inputs, outputs }) =>
			outputs.flatMap(({ id }) => {
				const source = video.routes.follow(id).pipe(Stream.map(Option.getOrUndefined))
				return [
					Variable.make(`output_${id}_input`, {
						name: `Label of input routed to output ${id}`,
						value: source.pipe(Stream.map((source) => labelOf(inputs, source))),
					}),
					Variable.make(`output_${id}_input_id`, {
						name: `Id of input routed to output ${id}`,
						value: source.pipe(Stream.map((source) => source ?? '?')),
					}),
				]
			}),
		),
		actions: [Route, RouteRouted, RouteToPrevious],
		feedbacks: [Routed],
		// Every source on every destination adds up, so a large hub gets presets for its first ports only.
		presets: Stream.map(ports.changes, ({ inputs, outputs }) =>
			outputs
				.slice(0, presetPorts)
				.flatMap((output) => inputs.slice(0, presetPorts).flatMap((input) => routePresets(output, input))),
		),
	})
})
