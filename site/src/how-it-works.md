# How it works

<div class="flow"><div><b>You</b><small>send a request</small></div><div><b>API</b><small>checks it</small></div><div><b>Database</b><small>keeps it</small></div><div><b>Worker</b><small>gets the next step from Temporal and does it</small></div><div><b>Agents</b><small>say what they want to do</small></div></div>

1. You send a request to the **API**: create a run, add an agent, start it.
2. The API checks the request and saves it in the **database** (PostgreSQL). Only then does it answer.
3. **Temporal**, a workflow engine, gives the work to a **worker**. If this worker stops, Temporal gives it to another one.
4. The worker gives the **agent** its next event. The agent answers with the actions that it wants.
5. The worker saves this answer. Only then does it send the messages and store the files.

The [example](example.md) shows what happens if a worker crashes. The [system map](https://github.com/eren23/runtime-orchestrator/blob/main/docs/pre-alpha-map.md) shows all parts and their code.

## Terms

| Term | Meaning |
|---|---|
| Run | A group of agents with its own budget. The API calls it an experiment |
| Agent | A name, a program, a state and an inbox. It needs no running process while it waits |
| Event | What wakes an agent, for example a start, a message or the reply of a model |
| Decision | The actions that an agent wants. They are saved before they happen |
| Artifact | A saved file. It never changes |
| Receipt | The answer of the API when it has saved a request |

## Requests

- `accepted` means that a request is saved, and not that it is done. The `status` of the agent shows its progress.
- If no answer comes, the request can still have worked. Send exactly the same request again, with the same ID. It counts one time.
- After a cancel, no new work starts. A call that was already sent can still finish and cost money.

The [API contract](https://github.com/eren23/runtime-orchestrator/blob/main/docs/protocol.md) describes each request.
