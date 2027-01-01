import { readFile, writeFile } from 'node:fs/promises'
import { Effect, Predicate } from 'effect'
import type { InputId, OutputId } from './config.ts'
import type { Ports } from './ports.ts'
import { Problem } from './problem.ts'

// A route file is "0 5,1 2 : comment", with destinations and sources counted from 0. Everything after the
// first colon is for people. The bmd-videohub module reads and writes the same files.

interface Saved {
	readonly routes: ReadonlyMap<OutputId, InputId>
	readonly history: ReadonlyMap<OutputId, readonly InputId[]>
}

const comment =
	"  : BMD uses zero based indexing when referencing source and destination so '0' in this file references port '1'.  You may add your own text here after the colon. \n\nRouting history: \n"

const failed = (action: string) => (cause: unknown) =>
	new Problem({
		message: `${action}: ${Predicate.hasProperty(cause, 'message') ? String(cause.message) : 'unknown error'}`,
	})

export const readRoutes = Effect.fn('RouteFile.read')(function* (path: string, { inputs, outputs }: Ports) {
	const text = yield* Effect.tryPromise({
		try: (signal) => readFile(path, { encoding: 'utf8', signal }),
		catch: failed('Could not read the file'),
	})
	const routes: (readonly [OutputId, InputId])[] = []
	// Check the whole file first, so a mistake in the middle does not leave half of it routed.
	for (const entry of text.split(':')[0].split(',')) {
		const [destination, source] = entry.trim().split(/\s+/)
		const output = outputs.find(({ id }) => String(id - 1) === destination)
		const input = inputs.find(({ id }) => String(id - 1) === source)
		if (!output || !input) {
			return yield* new Problem({
				message: `"${entry.trim()}" in ${path} is not a valid route. Nothing was changed.`,
			})
		}
		routes.push([output.id, input.id])
	}
	return routes
})

export const writeRoutes = Effect.fn('RouteFile.write')(function* (
	path: string,
	{ outputs }: Ports,
	{ routes, history }: Saved,
) {
	const known = outputs.flatMap(({ id }) => {
		const source = routes.get(id)
		return source === undefined ? [] : [{ id, source }]
	})
	if (!known.length) {
		return yield* new Problem({ message: 'The routes are not known, so there is nothing to save.' })
	}
	const line = known.map(({ id, source }) => `${id - 1} ${source - 1}`).join(',')
	const earlier = known.map(({ id, source }) =>
		[...(history.get(id) ?? []), source].map((input) => input - 1).join(','),
	)
	const log = known.map(({ id }, index) => `${id - 1} ${earlier[index]}\n`).join('')
	yield* Effect.tryPromise({
		try: (signal) => writeFile(path, line + comment + log, { encoding: 'utf8', signal }),
		catch: failed('Could not write the file'),
	})
	return known.length
})
