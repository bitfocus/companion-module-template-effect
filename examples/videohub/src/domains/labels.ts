import { Effect, Schema } from 'effect'
import { Action, Domain, Variables } from '../../../../src/module-api/index.ts'
import { commands } from '../hub/commands.ts'
import type { InputId, OutputId, Ports } from '../config.ts'
import { Shown, labelField, portField } from '../fields.ts'

const inputKey = (id: InputId) => `input_${id}`
const outputKey = (id: OutputId) => `output_${id}`

/** Live labels for the button text of any domain. */
export const labelText = {
	input: (id: InputId) => Variables.text(inputKey(id)),
	output: (id: OutputId) => Variables.text(outputKey(id)),
}

// Shows the labels of the hub, and changes them.
export const labels = Effect.fn('Labels')(function* (ports: Ports) {
	const { inputs, outputs } = ports
	const { renameInput, renameOutput } = yield* commands(ports)
	const all = [
		...inputs.map(({ id, label }) => ({ key: inputKey(id), title: `Label of input ${id}`, label })),
		...outputs.map(({ id, label }) => ({ key: outputKey(id), title: `Label of output ${id}`, label })),
	]
	const state = yield* Variables.make(
		Schema.Struct(Object.fromEntries(all.map(({ key, title }) => [key, Shown.annotate({ title })]))),
	)
	const RenameDestination = Action.make('rename_destination', {
		name: 'Video: Rename destination',
		options: Schema.Struct({ destination: portField('Destination', outputs), label: labelField('Dest name') }),
		run: ({ destination, label }) => renameOutput(destination, label),
	})
	const RenameSource = Action.make('rename_source', {
		name: 'Video: Rename source',
		options: Schema.Struct({ source: portField('Source', inputs), label: labelField('Src name') }),
		run: ({ source, label }) => renameInput(source, label),
	})

	return Domain.make('Labels', {
		variables: state,
		actions: [RenameDestination, RenameSource],
		reactions: [state.publish(Object.fromEntries(all.map(({ key, label }) => [key, label])))],
	})
})
