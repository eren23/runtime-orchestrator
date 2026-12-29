# Example: a message between two agents

The script in [Getting started](try-it.md) sends one message between two agents:

- **Agent A** waits for a start. Then it sends what it got to agent B.
- **Agent B** waits for a message. Then it saves it as a file.

Each agent is a fixed list of actions:

```python
'a': {'version': 'scripted/v1', 'copy_event': True, 'actions': [
    {'kind': 'message', 'recipient': 'b', 'from_event': True},
    {'kind': 'finish'}]}
'b': {'version': 'scripted/v1', 'copy_event': True, 'actions': [
    {'kind': 'artifact', 'from_event': True, 'media_type': 'application/json'},
    {'kind': 'finish'}]}
```

`from_event` takes the content of the message or the file from the event that woke the agent. `copy_event` saves this event as the state of the agent.

## What is saved

| Step | Saved in the database |
|---|---|
| The script makes a run and adds A and B | The run and two agents |
| It starts A with `{"answer": 42}` | The event, and a receipt with the state `accepted` |
| A decides to send a message | The decision of A |
| The worker sends the message | The message in the inbox of B, one time |
| B decides to save a file | The decision of B, and the file: 13 bytes with `{"answer":42}` |

At the end, the script reads the file back and checks its content:

```text
  "message": { ... "message": { "answer": 42 }, "recipient": "b" },
  "artifact_size": 13,
  "artifact_verified": true,
```

## Two crashes

A worker can crash at any time. The message must still arrive exactly one time.

<div class="steps">

1. Agent A gets its start. It decides to send 42 to agent B.
2. Worker 1 saves this decision in the database. It did not send anything yet.
3. Worker 1 crashes. Nothing is lost, because the database has the decision.
4. Temporal gives the open work to worker 2. Worker 2 reads the decision.
5. Worker 2 puts the message in the inbox of agent B and marks it as sent. The database saves both together, or none of them.
6. Worker 2 crashes too, before it can report that its work is done.
7. Temporal gives the work to worker 3. Worker 3 reads that the message is sent, so it does not send it again.
8. Agent B wakes up and gets 42, one time. This can happen at any time after step 5.

</div>

A test stops a real worker at step 3 and checks that agent B gets one message. The crash at step 6 has no test yet.

The full script is [`examples/two_agents.py`](https://github.com/eren23/runtime-orchestrator/blob/main/examples/two_agents.py).
