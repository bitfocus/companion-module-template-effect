import { InstanceStatus as Status } from '@companion-module/base'
import { Context, Effect, Equal, Layer, Option, Predicate, type Scope, Stream, SubscriptionRef } from 'effect'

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

// One condition that is either reported or not.
export interface StatusItem {
	readonly set: (message?: string) => Effect.Effect<void>
	readonly clear: Effect.Effect<void>
}

// One thing that moves between statuses, such as a connection.
export interface StatusTracker {
	readonly set: (status: Status, message?: string) => Effect.Effect<void>
	readonly clear: Effect.Effect<void>
}

type Publish = (status: Status, message?: string) => void

export class ModuleStatus extends Context.Service<
	ModuleStatus,
	{
		// Both start silent, and clear themselves when the scope that created them closes.
		readonly create: (status: Status) => Effect.Effect<StatusItem, never, Scope.Scope>
		readonly track: Effect.Effect<StatusTracker, never, Scope.Scope>
		// Publish the current state even if nothing has been reported, so a healthy module says so.
		readonly ready: Effect.Effect<void>
		readonly get: Effect.Effect<Option.Option<StatusReport>>
		readonly changes: Stream.Stream<StatusReport>
	}
>()('companion/ModuleStatus') {
	static readonly make = Effect.fn('ModuleStatus.make')(function* (publish: Publish) {
		const current = yield* SubscriptionRef.make<StatusReport | undefined>(undefined)
		let reports = new Map<symbol, StatusReport>()
		// Serialize the host write with the snapshot. A failed write can be retried.
		const publishNext = (change: () => Map<symbol, StatusReport> | undefined) =>
			SubscriptionRef.updateSomeEffect(current, (previous) =>
				Effect.sync(() => {
					const next = change()
					if (!next) {
						return Option.none()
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
		const update = (source: symbol, report?: StatusReport) =>
			publishNext(() => {
				if (Equal.equals(reports.get(source), report)) {
					return undefined
				}
				const next = new Map(reports)
				next.delete(source)
				if (report) {
					next.set(source, report)
				}
				return next
			})
		const track = Effect.gen(function* () {
			const source = Symbol('status')
			const scope = yield* Effect.scope
			const clear = update(source)
			yield* Effect.addFinalizer(() => clear)
			const set = (status: Status, message?: string) =>
				Effect.suspend(() =>
					// A callback can outlive its scope. It must not bring back a report nobody will clear.
					Predicate.isTagged(scope.state, 'Closed')
						? Effect.void
						: update(source, message === undefined ? { status } : { status, message }),
				)
			return { set, clear }
		})
		return ModuleStatus.of({
			create: (status) =>
				Effect.map(track, ({ set, clear }) => ({ set: (message) => set(status, message), clear })),
			track,
			ready: publishNext(() => reports),
			get: SubscriptionRef.get(current).pipe(Effect.map(Option.fromUndefinedOr)),
			changes: SubscriptionRef.changes(current).pipe(Stream.filter(Predicate.isNotUndefined)),
		})
	})
	static readonly create = (status: Status) => this.use((service) => service.create(status))
	static readonly track = this.use((service) => service.track)
	static readonly layer = (publish: Publish) => Layer.effect(this, this.make(publish))
}
