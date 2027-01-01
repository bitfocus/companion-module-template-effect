import { Effect, Schema } from 'effect'
import { Action, Domain, Field } from '../../../../src/module-api/index.ts'
import { commands } from '../hub/commands.ts'
import type { Ports } from '../config.ts'
import { Hub } from '../hub/state.ts'
import { readRoutes, writeRoutes } from '../route-file.ts'

const pathField = (label: string) =>
	Field.text({ label, default: 'C:\\VideoHub.txt', useVariables: true, minLength: 1 })

// Saves all routes in a file on the computer that runs Companion, and brings them back.
export const files = Effect.fn('Files')(function* (ports: Ports) {
	const { video } = yield* Hub
	const { routeAll } = yield* commands(ports)
	const Load = Action.make('load_route_from_file', {
		name: 'Route File: Load file',
		options: Schema.Struct({ source_file: pathField('Source File (ignores any locked outputs)') }),
		run: Effect.fn('Files.load')(function* ({ source_file }) {
			const routes = yield* readRoutes(source_file, ports)
			yield* routeAll(routes)
			yield* Effect.logInfo(`${routes.length} routes read from ${source_file}`)
		}),
	})
	const Store = Action.make('store_route_in_file', {
		name: 'Route File: Save file',
		options: Schema.Struct({ destination_file: pathField('Destination File') }),
		run: Effect.fn('Files.store')(function* ({ destination_file }) {
			const total = yield* writeRoutes(destination_file, ports, {
				routes: yield* video.routes.all,
				history: yield* video.history.all,
			})
			yield* Effect.logInfo(`${total} routes written to ${destination_file}`)
		}),
	})
	return Domain.make('Route files', { actions: [Load, Store] })
})
