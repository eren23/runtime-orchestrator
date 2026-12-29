# What works today

The short version: **it works on one machine for development. It is not ready for production.**

| Part | State |
|---|---|
| Runs, messages, files, and agents that are fixed scripts | Works. Tested with a real database and a real Temporal server |
| Pause, cancel and change the budget | Works. Tested the same way |
| Continue after a worker crashes | Works, with one exception. Tested with real crashes on one machine. **If the worker crashes during a call to an AI model, the reply is lost and that agent stops.** The kernel does not send the call again, because it could then pay twice |
| Agents that use a real AI model | Built. Not proven |
| Run an agent in a gVisor sandbox on Kubernetes | Tried in some tests on cloud hosts. Not proven |
| Survive the loss of a database host | **Not ready.** See below |
| Backup and restore | Not there |
| Many agents | The goal is 10,000 agents, with 1,000 of them active at the same time. **Never measured** |
| GPU, or one virtual machine for each agent | Not there |

## The problem that is still open

If the main database freezes and another host takes over, **the old host can still confirm a write that the new host does not have**. A test on three hosts showed this for one write.
The cause is probably in the software that switches the database hosts. We do not know a setting that prevents it.

So do not use it where you cannot lose data.

## The details

- [What is tested, and what remains](https://github.com/eren23/runtime-orchestrator/blob/main/docs/qualification.md)
- [What a safe setup with several hosts would need](https://github.com/eren23/runtime-orchestrator/blob/main/docs/ha-recovery.md)
- [The design and the goals](https://github.com/eren23/runtime-orchestrator/blob/main/docs/design.md)
