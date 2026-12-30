# runtime-orchestrator

runtime-orchestrator runs groups of AI agents and keeps their state in a database: the decisions, the messages, the budget and the results. After a crash, it knows what is done, what is not done, and what is unclear.

> **This is pre-alpha software.** Do not use it in production. [Status and limits](status.md) lists what works.

- **Agents.** Without Kubernetes, an agent can only be a fixed list of actions. An agent with your own code or an AI model runs on a Kubernetes cluster.
- **State.** Each decision, message and result is saved before the next step uses it.
- **Budget.** Each run has a limit on tokens and money. The highest possible cost of a step is reserved before the step starts.
- **Control.** You can pause or cancel a run. After a cancel, no new work starts.
- **Lost replies.** If the reply of a model call is lost, the agent gets an event that says so, and its code decides if it asks again. The call is never sent again without this decision, because it could then cost two times. Its highest possible cost stays reserved until the real cost is known.

[emergence](https://eren23.github.io/emergence/) is a lab for experiments with groups of agents. It can [use runtime-orchestrator](https://eren23.github.io/emergence/architecture.html#runtime-orchestrator) to run them. This is experimental.

The code is on [GitHub](https://github.com/eren23/runtime-orchestrator), with the Apache 2.0 license.
