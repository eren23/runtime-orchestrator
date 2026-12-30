# Status and limits

runtime-orchestrator works on one machine for development. It is not ready for production.

| Part | State |
|---|---|
| Runs, messages, files, and agents that are fixed lists of actions | Works. Tested with a real database and a real Temporal server |
| Pause, cancel, and change the limits of a run | Works. Tested the same way. The budget in tokens and money is fixed when you create the run |
| Continue after a worker crashes | Works. Tested by stopping a real worker. **An agent can still stop** after a crash during a call to a tool with no time limit, after an outage that is longer than the rest of the start or of a step in a sandbox, after an outage of more than 20 minutes, or after its fourth outage of more than five minutes in one run |
| A crash during a call to an AI model | The reply can be lost, but the agent continues. At the time limit of the call, it gets the event `reply_lost`, and its code decides if it asks again. The lost call can still cost money. Tested by stopping a real worker, with a test server in place of the AI model |
| A crash during a call to a tool | The same as for an AI model, if the tool has a time limit. The tool can have done its work, so the code of the agent must check that before it asks again. An operator settles the cost of the lost call. Tested by stopping a real worker, with a test server as the tool |
| Length of a run | 10 minutes by default, and 24 hours at most. A pause does not stop the clock |
| Number of agents | By default 32 in a run and 1,000 on a server, and 10,000 at most. **Large numbers were never measured** |
| Agents with your own code or an AI model | Need Kubernetes, with gVisor as the sandbox. They ran in some tests on cloud hosts. The records of these tests are not public, so this is not proven |
| Several database hosts | **Not safe.** See [Lost writes](#lost-writes) |
| Backup and restore | Not there |
| GPU, or one virtual machine for each agent | Not there |

## Lost writes

With several database hosts, another host takes over if the main one fails. In a test, the main host froze and another one took over. Then **the old host confirmed a write that the new host does not have**. The test used CloudNativePG 1.30.1, and no setting is known that prevents this.

Do not use runtime-orchestrator where you cannot lose data.

## Details

- [What is tested, and what remains](https://github.com/eren23/runtime-orchestrator/blob/main/docs/qualification.md)
- [What a safe setup with several hosts needs](https://github.com/eren23/runtime-orchestrator/blob/main/docs/ha-recovery.md)
- [The design and the goals](https://github.com/eren23/runtime-orchestrator/blob/main/docs/design.md)
