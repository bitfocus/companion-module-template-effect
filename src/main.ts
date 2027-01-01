import { Module } from './module-api/index.ts'
import { ConfigValues } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { discovery, saveInventory, sources } from './domains/sources.ts'
import { RemoteSession } from './remote-session.ts'
import { tally } from './domains/tally.ts'
import { upgrades } from './upgrades.ts'

export default Module.make({
	config: ConfigValues,
	upgrades,
	domains: [
		// Always available, so buttons can be edited while the remote is offline.
		counter,
		sources,
		tally,
		discovery,
		// Start with each connection, and stop when it ends.
		RemoteSession.whileConnected([saveInventory, activity]),
	],
})
