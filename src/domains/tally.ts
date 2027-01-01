import { Effect, Option, Schema, Stream } from 'effect'
import { Color } from '../colors.ts'
import { SourceId } from '../config.ts'
import { Field, domain, feedback } from '../module-api/index.ts'
import { RemoteSession, Tally } from '../remote-session.ts'

const TallyOptions = Schema.Struct({
	source: Field.integer({ label: 'Source ID', min: 1, max: 65535, default: 1 }).pipe(Schema.decodeTo(SourceId)),
})

// The remote only reports the sources that somebody is watching.
export const tally = Effect.gen(function* () {
	const watch = yield* RemoteSession.subscription((session, source: SourceId) => {
		const matching = (tally: Tally) => tally.source === source
		return {
			subscribe: session.send({ command: 'watchTally', source }),
			initial: session.request({ command: 'getTally', source }, { reply: Tally, matching }),
			updates: Tally,
			matching,
			unsubscribe: session.send({ command: 'unwatchTally', source }),
		}
	})

	return domain({
		name: 'Tally',
		feedbacks: {
			sourceLive: feedback({
				name: 'Source is live',
				options: TallyOptions,
				style: { bgcolor: Color.red, color: Color.white },
				when: ({ source }) => watch(source).pipe(Stream.map(Option.exists(({ live }) => live))),
			}),
		},
	})
})
