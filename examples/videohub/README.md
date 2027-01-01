# Videohub example

A complete module for a Blackmagic Videohub, to see how the template holds up with a real device. It has the same actions, feedbacks, options and variables as the [bmd-videohub module](https://github.com/bitfocus/companion-module-bmd-videohub), and a [test](test/videohub.test.ts) checks that they match. Its presets for encoders and momentary routing are not included.

It has been tested against [a fake hub](test/fake-hub.ts), not against real hardware.

| File                                             | What it holds                                                        |
| ------------------------------------------------ | -------------------------------------------------------------------- |
| [main.ts](src/main.ts)                           | What the module consists of                                          |
| [config.ts](src/config.ts)                       | The settings, and the ports that are remembered                      |
| [hub/protocol.ts](src/hub/protocol.ts)           | The text blocks of the Videohub protocol, as schemas                 |
| [hub/session.ts](src/hub/session.ts)             | The session: where to connect, the login, the heartbeat and `change` |
| [hub/state.ts](src/hub/state.ts)                 | The routes, locks and history that the hub has reported              |
| [hub/commands.ts](src/hub/commands.ts)           | Everything the module asks of the hub                                |
| [fields.ts](src/fields.ts)                       | Options and variables that the domains share                         |
| [colors.ts](src/colors.ts)                       | The colors that buttons use                                          |
| [route-file.ts](src/route-file.ts)               | Reads and writes route files                                         |
| [domains/sync.ts](src/domains/sync.ts)           | Runs during a session, and keeps what we know up to date             |
| [domains/controls.ts](src/domains/controls.ts)   | Builds the domains below again when the ports change                 |
| [domains/routing.ts](src/domains/routing.ts)     | Routes a source to a destination                                     |
| [domains/selection.ts](src/domains/selection.ts) | Selects a destination, then a source, with TAKE and encoders         |
| [domains/locks.ts](src/domains/locks.ts)         | Locks destinations                                                   |
| [domains/labels.ts](src/domains/labels.ts)       | Renames sources and destinations                                     |
| [domains/serial.ts](src/domains/serial.ts)       | The same for serial ports                                            |
| [domains/files.ts](src/domains/files.ts)         | Saves and loads all routes                                           |

Run `yarn package:videohub` in the root of the repository to build it. `yarn check` covers it too.
