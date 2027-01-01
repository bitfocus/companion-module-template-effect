import { Layer } from 'effect'
import { Module } from '../../../src/module-api/index.ts'
import { ConfigValues } from './config.ts'
import { controls } from './domains/controls.ts'
import { Selection } from './domains/selection.ts'
import { sync } from './domains/sync.ts'
import { Videohub } from './hub/session.ts'
import { Hub } from './hub/state.ts'

export default Module.make({
	config: ConfigValues,
	// What the hub has reported, and what is selected.
	layer: Layer.mergeAll(Hub.layer, Selection.layer),
	domains: [
		// Stays while the hub is offline, with the ports it had last time.
		controls,
		// Keeps the state of the hub up to date during each connection.
		Videohub.whileConnected([sync]),
	],
})
