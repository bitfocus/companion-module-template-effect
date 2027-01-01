import { Effect, Option, Schema, Stream } from 'effect'
import { action, domain, feedback } from '../../../../src/module-api/index.ts'
import { Color } from '../colors.ts'
import { commands } from '../hub/commands.ts'
import type { InputId, OutputId, Port, Ports } from '../config.ts'
import { ignoreLock, labelOf, portField, portVariables } from '../fields.ts'
import { Hub } from '../hub/state.ts'
import { Problem } from '../problem.ts'
import { labelText } from './labels.ts'

const presetPorts = 40

// Routes one named source to one named destination.
export const routing = Effect.fn('Routing')(function* (ports: Ports) {
	const { inputs, outputs } = ports
	const { video } = yield* Hub
	const { route, routePrevious } = yield* commands(ports)
	const sources = yield* portVariables(outputs, [
		{
			key: (id) => `output_${id}_input`,
			title: (id) => `Label of input routed to output ${id}`,
			show: (routes: ReadonlyMap<OutputId, InputId>, id) => labelOf(inputs, routes.get(id)),
		},
		{
			key: (id) => `output_${id}_input_id`,
			title: (id) => `Id of input routed to output ${id}`,
			show: (routes: ReadonlyMap<OutputId, InputId>, id) => routes.get(id) ?? '?',
		},
	])
	const destination = portField('Destination', outputs)

	// Every source on every destination adds up, so a large hub gets presets for its first ports only.
	const pairs = outputs
		.slice(0, presetPorts)
		.flatMap((output) => inputs.slice(0, presetPorts).map((input) => ({ output, input })))
	const routePresets = (output: Port<OutputId>, input: Port<InputId>) => {
		const preset = {
			text: labelText.input(input.id),
			press: {
				id: 'route' as const,
				options: { source: input.id, destination: output.id, ignore_lock: false },
			},
			when: { id: 'input_bg' as const, options: { input: input.id, output: output.id } },
		}
		const name = `${input.label} to ${output.label}`
		return [
			[`route_${output.id}_${input.id}`, { ...preset, name, group: `To ${output.id}: ${output.label}` }],
			[
				`route_momentary_${output.id}_${input.id}`,
				{
					...preset,
					name: `${name} while pressed`,
					group: `To ${output.id}: ${output.label}, while pressed`,
					release: {
						id: 'route_to_previous' as const,
						options: { destination: output.id, ignore_lock: false },
					},
				},
			],
		] as const
	}

	return domain({
		name: 'Routing',
		variables: sources.variables,
		actions: {
			route: action({
				name: 'Video: Route source to destination',
				options: Schema.Struct({
					source: portField('Source', inputs),
					destination,
					ignore_lock: ignoreLock,
				}),
				run: ({ source, destination, ignore_lock }) => route(destination, source, ignore_lock),
			}),
			route_routed: action({
				name: 'Video: Route source to destination, based on another destination',
				options: Schema.Struct({
					source_routed_to_destination: portField('Destination to take routed source from', outputs),
					destination,
					ignore_lock: ignoreLock,
				}),
				run: Effect.fn('Routing.copy')(function* ({
					source_routed_to_destination: other,
					destination,
					ignore_lock,
				}) {
					const source = yield* Effect.map(video.routes.get(other), Option.getOrUndefined)
					if (source === undefined) {
						return yield* new Problem({ message: `The source on destination ${other} is not known.` })
					}
					yield* route(destination, source, ignore_lock)
				}),
			}),
			route_to_previous: action({
				name: 'Video: Return to previous route',
				options: Schema.Struct({ destination, ignore_lock: ignoreLock }),
				run: ({ destination, ignore_lock }) => routePrevious(destination, ignore_lock),
			}),
		},
		feedbacks: {
			input_bg: feedback({
				name: 'Video: Destination has specific source routed',
				options: Schema.Struct({ input: portField('Source', inputs), output: destination }),
				style: { bgcolor: Color.yellow, color: Color.black },
				when: ({ input, output }) => video.routes.follow(output).pipe(Stream.map(Option.contains(input))),
			}),
		},
		presets: Object.fromEntries(pairs.flatMap(({ output, input }) => routePresets(output, input))),
		reactions: [video.routes.changes.pipe(Stream.runForEach(sources.show))],
	})
})
