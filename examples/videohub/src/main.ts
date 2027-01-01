import { Layer } from 'effect'
import { Module } from '../../../src/module-api/index.ts'
import { ConfigValues } from './config.ts'
import { files } from './domains/files.ts'
import { labels } from './domains/labels.ts'
import { locks } from './domains/locks.ts'
import { routing } from './domains/routing.ts'
import { selection } from './domains/selection.ts'
import { serial } from './domains/serial.ts'
import { sync } from './domains/sync.ts'
import { Videohub } from './hub/session.ts'
import { Hub } from './hub/state.ts'
import { HubPorts } from './ports.ts'

export default Module.make({
	config: ConfigValues,
	// What the hub has reported.
	layer: Layer.mergeAll(Hub.layer, HubPorts.layer),
	domains: [
		// Stay while the hub is offline, with the ports it had last time.
		selection,
		routing,
		locks,
		labels,
		files,
		serial,
		// Keeps the state of the hub up to date during each connection.
		Videohub.whileConnected([sync]),
	],
})
