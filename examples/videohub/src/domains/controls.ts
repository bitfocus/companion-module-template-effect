import { Effect } from 'effect'
import { Domain } from '../../../../src/module-api/index.ts'
import { ConfigValues, knownPorts } from '../config.ts'
import { files } from './files.ts'
import { labels } from './labels.ts'
import { locks } from './locks.ts'
import { routing } from './routing.ts'
import { selection } from './selection.ts'
import { serial } from './serial.ts'

// The hub decides how many ports there are and what they are called. Everything is built from that.
export const controls = Effect.gen(function* () {
	const ports = yield* ConfigValues.select(knownPorts)
	return yield* Domain.dynamic(ports.changes, (ports) => {
		const video =
			ports.inputs.length && ports.outputs.length
				? [selection(ports), routing(ports), locks(ports), labels(ports), files(ports)]
				: []
		return ports.serials.length ? [...video, serial(ports)] : video
	})
})
