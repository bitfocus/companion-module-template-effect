# Effect Videohub

Controls a Blackmagic Videohub over the network. This is an example for module developers, with the same actions, feedbacks and variables as the **bmd-videohub** module. Use that one for a show.

## Connect

Select your hub under **Device**, or select **Manual** and enter its IP address. The size and the labels are filled in when the hub answers, and remembered while it is offline. To prepare buttons without a hub, set the counts yourself.

Inputs and outputs are numbered from 1. Monitoring outputs come after the other outputs: with 40 outputs, the first monitoring output is 41.

## Actions

| Action                                                                              | What it does                                                                            |
| ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| **Video: Route source to destination**                                              | Routes one source directly                                                              |
| **Video: Route source to destination, based on another destination**                | Copies what another destination shows                                                   |
| **Video: Return to previous route**                                                 | Goes back one step. Press it again to go back further                                   |
| **Video: Select destination**                                                       | Selects the destination for the actions below                                           |
| **Video: Step selected destination**                                                | Selects the next or previous one, for a rotary encoder                                  |
| **Video: Route source to selected destination**                                     | Routes the source, or queues it when **Enable Take** is on                              |
| **Video: Step source routed to destination**                                        | Routes or queues the next or previous source, for a rotary encoder                      |
| **Video: Take queued route** and **Clear queued route**                             | Routes what waits, or forgets it                                                        |
| **Video: Rename source** and **Rename destination**                                 | Changes a label in the hub                                                              |
| **Lock: Change destination lock state**                                             | Locks, unlocks or toggles. **Force** first removes a lock that somebody else set        |
| **Serial: Route port**, **Rename port** and **Lock: Change serial port lock state** | The same for serial ports, on hubs that have them                                       |
| **Route File: Save file** and **Load file**                                         | Saves all routes on the Companion computer, and brings them back. Loading ignores locks |

A locked destination is left alone unless **Ignore Lock** is on, and the log says so. Every option accepts an expression.

## Presets

- **Selection** has buttons for a router panel, Take and Clear, and two for rotary encoders. Turn one to select a destination. Turn the other to change its source, and press it to take.
- **Routing** has a button for each source on each destination. **While pressed** goes back to the previous source when you release it. Hubs with more than 40 inputs or outputs get these for the first 40. Copy one and change its options for the others.
- **Locks** and **Serial ports** have a button for each port.

## Feedbacks

Buttons can show which source is on a destination, what is selected, what waits for TAKE and what is locked. They turn off while the hub is offline, because somebody can change the routes in the meantime.

## Variables

| Variable                                                                                     | Shows                                  |
| -------------------------------------------------------------------------------------------- | -------------------------------------- |
| `input_1`, `output_1`, `serial_1`                                                            | Labels                                 |
| `output_1_input`, `output_1_input_id`, `serial_1_route`                                      | What is routed there                   |
| `output_1_lock_state`, `serial_1_lock_state`                                                 | `Unlocked`, `Owned` by us, or `Locked` |
| `selected_destination`, `selected_source`, `selected_queued_source`, and the same with `_id` | The selection                          |

A question mark means that the value is not known.
