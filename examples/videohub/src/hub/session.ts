import { Duration, Effect, Option, Schema } from 'effect'
import { ConnectionError, Session, Transport } from '../../../../src/module-api/index.ts'
import { ConfigValues, address } from '../config.ts'
import { Problem } from '../problem.ts'
import { Ack, type Change, Device, Incoming, Nak, Outgoing } from './protocol.ts'

// The hub starts by describing itself, and then reports every change, also those from its front panel.
export class Videohub extends Session.Service<Videohub>()('videohub/Videohub', {
	connect: ConfigValues.read((config) =>
		Option.map(address(config), (target) => Transport.tcp({ ...target, delimiter: '\n\n' })),
	),
	format: 'text',
	incoming: Incoming,
	outgoing: Outgoing,
	login: Effect.fn('Videohub.login')(function* (session) {
		const { body } = yield* session.next(Device)
		if ((body['Device present'] ?? 'true') !== 'true') {
			return yield* new ConnectionError({ kind: 'transient', message: 'The Videohub is not ready yet.' })
		}
		return {
			model: body['Model name'] ?? 'Videohub',
			inputs: body['Video inputs'] ?? 0,
			outputs: body['Video outputs'] ?? 0,
			monitors: body['Video monitoring outputs'] ?? 0,
			serials: body['Serial ports'] ?? 0,
		}
	}),
	heartbeat: { every: Duration.seconds(10), command: { title: 'PING', body: [] }, reply: Ack },
}) {
	/**
	 * Asks for a change, one at a time, because the hub drops commands that come too fast. Success only means
	 * that it understood. What really changed is what it reports afterwards.
	 */
	static readonly change = Effect.fn('Videohub.change')(function* (change: Change) {
		const { title } = yield* Videohub.request(change, { reply: Schema.Union([Ack, Nak]) })
		if (title === 'NAK') {
			return yield* new Problem({ message: 'The Videohub did not understand the change.' })
		}
	})
}
