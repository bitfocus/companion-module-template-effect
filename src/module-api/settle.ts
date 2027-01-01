import { Effect } from 'effect'

// A stream with a buffer, a merge or a debounce listens in a fiber of its own, which starts one round later.
// Each of these can be inside another. Counting rounds instead of time also works on a busy machine.
export const settle = Effect.yieldNow.pipe(Effect.repeat({ times: 10 }), Effect.asVoid)
