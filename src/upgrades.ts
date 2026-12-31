import { Upgrade } from './module-api/index.ts'

// Companion records progress by index. Append new effects after all published upgrades.
export const upgrades: readonly Upgrade[] = [Upgrade.defaultOption('add', 'amount', 1)]
