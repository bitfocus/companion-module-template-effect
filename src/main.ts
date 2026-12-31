import { Effect } from 'effect'
import { Connection, Domain, Module, type Settings } from './module-api/index.ts'
import { BaseConfig } from './config.ts'
import { counter } from './domains/counter.ts'
import { activity } from './domains/activity.ts'
import { sources } from './domains/sources.ts'
import { Feed } from './feed.ts'
import { upgrades } from './upgrades.ts'

export const make = Effect.fn('Example.make')(
	function* (settings: Settings<BaseConfig>) {
		const feed = yield* Feed
		yield* Domain.mount([sources, counter(settings)])
		const connection = yield* Connection.make({
			whileConnected: Domain.mount([activity]),
		})
		return {
			configure: (config: BaseConfig) => connection.replace(feed.connection(config)),
			invalidConfig: connection.stop,
		}
	},
	(setup, settings) => Effect.provideServiceEffect(setup, Feed, Feed.make(settings)),
)

export default Module.define({ config: BaseConfig, upgrades, make })
