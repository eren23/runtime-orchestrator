# runtime-orchestrator

**A small control plane that runs groups of AI agents and remembers what they did.**

Agents that run for a long time meet the same problems. The machine stops. A reply gets lost. The same step runs two times, and you pay two times.
This program keeps the plan, the messages, the budget and the results in a database. After a crash, it knows what is done, what is not, and what is unclear.

> **This is pre-alpha software.** It works on one machine for development. Do not use it in production. [What works today](status.md) says what is tested and what is not.

## What it does

- **Remembers.** Each decision, message and result is saved before the next step uses it.
- **Limits.** Each run has a budget for tokens and money. The cost of a step is reserved before the step starts.
- **Stops.** You can pause or cancel a run at any time. After a cancel, no new work starts.
- **Is honest about doubt.** If a reply is lost, it does not guess. It keeps the step open and keeps the money reserved, until it knows more.

## What it is not

- It is not an agent framework. It does not write prompts or choose a model for you.
- It is not a hosted service. You run it yourself.

## Which project do I need?

| You want to | Use |
|---|---|
| Run experiments with groups of agents | The lab, [emergence](https://eren23.github.io/emergence/). It does not need this program |
| See how to run agents that survive a crash | This program |

The lab can also use this program to run its experiments. That part is experimental.

The code is on [GitHub](https://github.com/eren23/runtime-orchestrator), with the Apache 2.0 license.
