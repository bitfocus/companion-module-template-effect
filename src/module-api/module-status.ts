import { InstanceStatus as Status } from '@companion-module/base'
import { Context, Effect, Equal, Layer, Predicate, type Scope } from 'effect'

interface StatusReport {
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
	}
>()('companion/ModuleStatus') {
	static readonly make = (publish: Publish) => {
		let reports = new Map<symbol, StatusReport>()
		let published: StatusReport | undefined
		// Nothing is remembered until the host has accepted it, so a failed write can be retried.
		const apply = (next: Map<symbol, StatusReport>) => {
			// At equal priority the most recently changed source wins.
			let effective: StatusReport = { status: Status.Ok }
			for (const candidate of next.values()) {
				if (priority[candidate.status] >= priority[effective.status]) {
					effective = candidate
				}
			}
			if (!Equal.equals(published, effective)) {
				publish(effective.status, effective.message)
				published = effective
			}
			reports = next
		}
		const update = (source: symbol, report?: StatusReport) =>
			Effect.sync(() => {
				if (Equal.equals(reports.get(source), report)) {
					return
				}
				const next = new Map(reports)
				next.delete(source)
				if (report) {
					next.set(source, report)
				}
				apply(next)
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
			ready: Effect.sync(() => apply(reports)),
		})
	}
	static readonly create = (status: Status) => this.use((service) => service.create(status))
	static readonly track = this.use((service) => service.track)
	static readonly layer = (publish: Publish) => Layer.sync(this, () => this.make(publish))
}
