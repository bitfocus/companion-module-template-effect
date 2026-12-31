import { InstanceStatus as Status } from '@companion-module/base'
import { Context, Effect, Equal, Layer, Option, Predicate, Stream, SubscriptionRef } from 'effect'

export interface StatusReport {
	readonly status: Status
	readonly message?: string
}

const priority = {
	[Status.Ok]: 0,
	[Status.UnknownWarning]: 1,
	[Status.Connecting]: 2,
	[Status.Disconnected]: 3,
	[Status.ConnectionFailure]: 4,
	[Status.UnknownError]: 5,
	[Status.InsufficientPermissions]: 6,
	[Status.AuthenticationFailure]: 7,
	[Status.BadConfig]: 8,
} satisfies Record<Status, number>

type Source = string | symbol
type Publish = (status: Status, message?: string) => void

export class ModuleStatus extends Context.Service<
	ModuleStatus,
	{
		readonly set: (source: Source, status: Status, message?: string) => Effect.Effect<void>
		readonly clear: (source: Source) => Effect.Effect<void>
		readonly get: Effect.Effect<Option.Option<StatusReport>>
		readonly changes: Stream.Stream<StatusReport>
	}
>()('companion/ModuleStatus') {
	static readonly make = Effect.fn('ModuleStatus.make')(function* (publish: Publish) {
		const current = yield* SubscriptionRef.make<StatusReport | undefined>(undefined)
		let reports = new Map<Source, StatusReport>()
		// Serialize the host write with the snapshot. A failed write can be retried.
		const update = (source: Source, report?: StatusReport) =>
			SubscriptionRef.updateSomeEffect(current, (previous) =>
				Effect.sync(() => {
					if (Equal.equals(reports.get(source), report)) {
						return Option.none()
					}
					const next = new Map(reports)
					next.delete(source)
					if (report) {
						next.set(source, report)
					}
					// At equal priority the most recently changed source wins.
					let effective: StatusReport = { status: Status.Ok }
					for (const candidate of next.values()) {
						if (priority[candidate.status] >= priority[effective.status]) {
							effective = candidate
						}
					}
					const changed = !Equal.equals(previous, effective)
					if (changed) {
						publish(effective.status, effective.message)
					}
					reports = next
					return changed ? Option.some(effective) : Option.none()
				}),
			)
		return ModuleStatus.of({
			set: (source, status, message) => update(source, message === undefined ? { status } : { status, message }),
			clear: (source) => update(source),
			get: SubscriptionRef.get(current).pipe(Effect.map(Option.fromUndefinedOr)),
			changes: SubscriptionRef.changes(current).pipe(Stream.filter(Predicate.isNotUndefined)),
		})
	})
	static readonly layer = (publish: Publish) => Layer.effect(this, this.make(publish))
}
