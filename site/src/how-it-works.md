# How it works

<div class="flow"><div><b>You</b><small>send a request</small></div><div><b>API</b><small>checks it</small></div><div><b>Database</b><small>keeps it</small></div><div><b>Worker</b><small>does the next step, when Temporal wakes it</small></div><div><b>Agents</b><small>say what they want to do</small></div></div>

1. You send a request to the **API**: make a run, add an agent, start it.
2. The API writes it to the **database** (PostgreSQL) and says "accepted".
3. **Temporal** wakes a **worker**. If the worker stops, Temporal wakes another one.
4. The worker gives the **agent** its next event. The agent answers with what it wants to do.
5. The worker saves that answer. Only then does it send the messages and store the files.

The page [Example](example.md) shows step by step what happens if a worker crashes.

## The words we use

| Word | Meaning |
|---|---|
| Run | One experiment with its own budget and agents. The API calls it an experiment |
| Agent | A name, a program, a memory and an inbox. It uses no machine while it waits |
| Event | Something that wakes an agent: a start, or a message |
| Decision | What the agent wants to do next. It is saved before it happens |
| Artifact | A file that an agent made. It never changes |
| Receipt | The proof that your request was accepted |

## Four rules

These rules explain most of what can look strange at first.

- **Accepted is not done.** "Accepted" means that your request is saved. To see if it is done, look at the receipt of a command, or at the agent.
- **Unknown is not failed.** If you get no reply, the request can still have worked. Send the same request again with the same ID. It counts one time.
- **Cancelled is not stopped yet.** A cancel blocks new work at once. Work that already runs on another machine can take longer to stop.
- **A lost reply can still cost money.** The budget stays reserved until it is clear what happened.

## Read more

The [system map](https://github.com/eren23/runtime-orchestrator/blob/main/docs/pre-alpha-map.md) shows all the parts and where the code is. The [API contract](https://github.com/eren23/runtime-orchestrator/blob/main/docs/protocol.md) has each request.
