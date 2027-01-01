import { Effect, Schema, Stream } from 'effect'
import { Action, Domain, Variable, Variables } from '../../../../src/module-api/index.ts'
import { commands } from '../hub/commands.ts'
import type { InputId, OutputId } from '../config.ts'
import { labelField, portField } from '../fields.ts'
import { livePorts } from '../ports.ts'

const inputKey = (id: InputId) => `input_${id}`
const outputKey = (id: OutputId) => `output_${id}`

/** Live labels for the button text of any domain. */
export const labelText = {
	input: (id: InputId) => Variables.text(inputKey(id)),
	output: (id: OutputId) => Variables.text(outputKey(id)),
}

// Shows the labels of the hub, and changes them.
export const labels = Effect.gen(function* () {
	const ports = yield* livePorts
	const { renameInput, renameOutput } = yield* commands

	const RenameDestination = Action.make('rename_destination', {
		name: 'Video: Rename destination',
		options: Schema.Struct({
			destination: portField('Destination', ports.outputs),
			label: labelField('Dest name'),
		}),
		run: ({ destination, label }) => renameOutput(destination, label),
	})
	const RenameSource = Action.make('rename_source', {
		name: 'Video: Rename source',
		options: Schema.Struct({ source: portField('Source', ports.inputs), label: labelField('Src name') }),
		run: ({ source, label }) => renameInput(source, label),
	})

	return Domain.make('Labels', {
		variables: Stream.map(ports.changes, ({ inputs, outputs }) => [
			...inputs.map(({ id, label }) =>
				Variable.make(inputKey(id), { name: `Label of input ${id}`, value: label }),
			),
			...outputs.map(({ id, label }) =>
				Variable.make(outputKey(id), { name: `Label of output ${id}`, value: label }),
			),
		]),
		actions: [RenameDestination, RenameSource],
	})
})
