# Effect Counter

Set **Target count** to a whole number from 1 to 9999. The default is 10. Leave **Counter WebSocket URL** blank to count locally. Changing the target keeps the count. Automatic reconnects keep the count. Restarting the module resets it.

## Presets

- **Count up** adds one, shows the count and target, and turns green once the count reaches the target.
- **Reset count** sets the count to zero and keeps the remote activity history.
- **Request sources** asks the connected server for its current list of sources. Pressing it offline only logs a warning. Each source gets a preset that selects it and highlights the selection. Its button text follows name changes.
- **Clear remote activity** appears while connected and shows the number of updates and the last increment for this session. It turns blue when updates arrive. Press it to clear the history and keep the count.

## Remote input

Enter a trusted WebSocket address starting with `ws://` or `wss://`. Prefer `wss://` on a network. Send one JSON object per message, for example `{"amount":3}`. The amount must be a whole number from 1 to 9999. Every valid message adds to the count and updates the activity history. Local presses do not change that history.

The connection retries temporary failures automatically, and notices within about 30 seconds when a server disappears. Local buttons still work during an outage. Remote activity values clear on disconnect and start from zero on reconnect. Messages sent while disconnected may be missed. Correct the settings and save again if Companion reports a configuration or authentication error.

## Custom buttons

To build your own **Count up** button, start with a blank button and a target of 3.

1. Add the **Add to count** action and set **Amount** to 1. The action accepts whole numbers from 1 to 9999.
2. Set the button text to `$(counter:count) / $(counter:target)`. Replace `counter` with your connection label.
3. Add the **Count has reached the target** feedback. The button turns green when the count reaches 3 and stays green until the count falls below the target.

The **Amount left to reach the target** value feedback returns the remaining amount as a number. For example, a count of 1 and target of 3 returns 2. Once the target is reached it returns 0.

For remote activity, use `$(counter:updates)` and `$(counter:lastAmount)` in button text and **Received a remote update** to highlight the button.

## Discovered sources

Set **Manual source count** to 0 for automatic discovery. Companion remembers the last inventory for the configured URL and restores those controls while reconnecting. Reopen settings to see **Last detected device**. A new URL waits for its own report.

For offline programming, set a count from 1 to 1024. This fixes the source IDs to 1 through that count. Discovered names still appear for matching IDs. Return to 0 to follow the device's full list.

Press **Request sources** to send `{"command":"requestSources"}` to the server. The server can reply with its current inventory or announce changes on its own.

A server can announce a complete list of sources with a message such as `{"model":"Router Mini","sources":[{"id":2,"label":"Camera"},{"id":7,"label":"Replay"}]}`. The **Select source** action changes the local selection, and **Source selected** highlights the corresponding button. This example does not send routing commands.

Use `$(counter:selectedSource)` for the selected name and `$(counter:source_7)` for the current label of source 7. The server can rename sources by sending the updated list with the same numeric IDs. IDs must be unique integers from 1 to 65535. Send `{"model":"Router Mini","sources":[]}` to remove the source controls.

## Tally

The **Source is live** feedback turns a button red while a source is on air. Add it to any button and enter the **Source ID**.

The module asks the server only for the sources that are in use. For source 7 it sends `{"command":"watchTally","source":7}` and then `{"command":"getTally","source":7}`. The server replies with `{"source":7,"live":true}`, and sends the same kind of message whenever that changes. When the last button for a source is removed, the module sends `{"command":"unwatchTally","source":7}`.

The button is not red while the server is disconnected. The module asks again after it reconnects.
