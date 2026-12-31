import definition from './main.ts'
import { toCompanion } from './module-api/index.ts'

const app = toCompanion(definition)
export const UpgradeScripts = app.UpgradeScripts
export default app.Instance
