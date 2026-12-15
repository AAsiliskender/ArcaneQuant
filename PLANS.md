# Planning work in ArcaneQuant

Choose the planning record by the effort and milestones the work needs. Decide whether to write a permanent system specification by the kind of change.

| Example | Planning record | System specification |
| --- | --- | --- |
| Five-minute fix to a stale import, or a small utility function | Conversation and recovery note | None |
| Thirty-minute investigation and fix for a reference-resolution bug | Execution plan | None |
| Ten-minute addition of a self-contained subsystem | Conversation and recovery note | Create a spec |
| Rework of how the storage subsystem synchronises monthly data | Execution plan | Update or create the storage spec |

## Short tasks

State the intended outcome and checks in the conversation. At the start of the work, save a short Markdown recovery note in `docs/temps/plans/<task>.md` and give its path in the conversation. Use a descriptive task name. Record the objective, affected paths, any decision already made, the last verified result, and the next action. For a new system, link its spec. Refresh the note when the next action changes or before a pause. This folder is local to the checkout and ignored by Git.

## Large tasks

An estimate of **15 minutes or more** or **multiple independently verifiable milestones** is a sign to use a tracked execution plan. Write it in `docs/plans/<task>.md`. If short work grows, carry its decisions and verified results into the plan and point the recovery note to it. A teammate should be able to resume from the plan and the checkout alone.

Give each milestone an observable result. For example, a storage refactor might first demonstrate that the existing public loader still reads an archived monthly CSV. A later milestone might establish that a failed sync leaves the previous dataset readable in a disposable PostgreSQL database. Record which path each check exercised.

For parallel assignments, link the shared plan to the individual [agent task records](docs/agents/README.md#files-each-agent-owns). Keep cross-component decisions in the shared plan and worker-specific evidence in the corresponding record.

### Execution plan skeleton

Use these headings in the task file. Fill them with the details needed to resume that particular task.

```md
# <Observable outcome>

## Purpose and context
Describe the caller, current behavior, intended change, and affected entry points.
Identify relevant files, dependencies, compatibility commitments, and any system spec.

## Milestones and acceptance
For each milestone, give the change, an exact check, and the expected result.
State the working directory and environment where they matter.

## Progress
- [ ] <Timestamp> — <Next verifiable step>

## Discoveries
Record unexpected behavior and the fixture, command, or observation that showed it.

## Decision log
Record each consequential choice, its date, who made it, and why.

## Recovery and handoff
Identify the last verified state, any outstanding dependency, and the next action.
For work that can fail partway, explain how to inspect the state and retry safely.

## Outcomes
Record what worked, checks actually run, remaining gaps, and lessons for future work.
```

Update progress at milestones and pauses. If a decision changes, revise the affected steps and record which earlier decision it supersedes.

## Permanent system specifications

Create or update `docs/specs/<system>.md` when introducing a system, substantially reworking one, or carrying out a major refactor. Use a stable system name and keep its spec with the implementation as it evolves. Ordinary corrections, bug fixes, individual functions, and utilities need no spec of their own. Their tests and relevant docstrings can capture the corrected behavior.

A spec describes the system's purpose, responsibilities, public interfaces, and observable behavior. Include data formats, units, timing, error handling, and compatibility where callers depend on them. Give at least one example that demonstrates the contract. For a hypothetical new study runner, that could be a colleague selecting the same stored bars and parameters and obtaining the same named result. Put the implementation sequence and progress in the planning record.
