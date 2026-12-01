# Working on ArcaneQuant

ArcaneQuant is a Python framework for market-data research and algorithmic trading. Follow a change from its entry point to the result a researcher or desktop user can observe. Use the current checkout as the source of truth for implementation and the latest applicable release tag for compatibility.

## Scope and authority

- Inspect the branch, staged and unstaged changes, and untracked files before editing. Preserve work outside the request. Keep ordinary work local. Commit, publish, or change the user's branch when the request authorizes that action.
- An explicit request for a named release workflow authorizes its documented Git steps together. For example, branch publication includes the signed branch commit, push, and PR. Merging and post-merge tagging require their own authorization. Use the existing script and skill for the chosen workflow. The user handles GPG passphrase prompts.
- Continue through implementation, verification, and handoff within the agreed scope. Bring a decision to the owner when it changes the contract, requires additional authority, or depends on information only the owner has.

## Plans and system specifications

Use [PLANS.md](PLANS.md) to choose the work record. An estimate of 15 minutes or more, or multiple independently verifiable milestones, signals a large task. Keep its execution plan in `docs/plans/<task>.md`. For shorter work, plan in the conversation and save a recovery note in `docs/temps/plans/<task>.md`.

Create or update `docs/specs/<system>.md` for a new system, substantial rework, or major refactor. A quick system addition still needs its spec. Fixes and small utilities need no spec of their own, even when investigation takes long enough to warrant an execution plan.

## Repository entry points and skills

| Change or request | Start here |
| --- | --- |
| Public imports, data acquisition, manifests, storage | [Public package](arcanequant/__init__.py), [library exports](arcanequant/quantlib/__init__.py), then the affected `data_manager`, `data_manifest_manager`, or `sql_manager` module |
| Process execution and references | [Model engine](arcanequant/quantlib/model_manager.py), [registered operations](arcanequant/quantlib/operation.py), [reference resolution](arcanequant/quantlib/resolution.py) |
| Desktop actions | Trace the QML handler through the [Python backend](arcanequant/fend/backend_interfacer.py) into the library and back to the displayed model. |
| Changelog or release | [Changelog skill](.agents/skills/write-changelog/SKILL.md), [manual release](.agents/skills/commit-update-manual/SKILL.md), [automatic release](.agents/skills/commit-update-auto/SKILL.md), or [branch publication](.agents/skills/commit-update-branch-auto/SKILL.md), according to the request |
| Agent identities or assignments | [Identity prompt](.agents/skills/prompt-agent-identity/SKILL.md), [task prompt](.agents/skills/prompt-agent-task/SKILL.md), and the team guide below |

## Compatibility and review

- Preserve released public imports, positional calls, and supported CSV, manifest, and PostgreSQL formats. Identify affected callers or stored data and agree on a migration before breaking a contract. Check package re-exports when renaming a module or symbol. Notebooks can show how a researcher uses the library and where an interface is still experimental.
- Use the smallest change that meets the requirement. Review the full intended diff, including local edits under review. For a branch review, compare against the target merge base. Tie findings to a supported input and explain the observable consequence. For a change involving repeated writes or a failed sync, check what remains readable after failure and what a retry does.
- Test at the public boundary with an independently expected result. For example, replace a model engine asset and resolve the same reference again. For a storage change, exercise an existing monthly fixture and check the returned rows, timestamps, and units. Run focused checks while iterating and the applicable [contributor tests](CONTRIBUTING.md#running-tests) before handoff.
- Update the source docstring and affected guides or examples in the same PR when behavior changes. Explain constraints a caller needs, such as time ordering, return shape, or mutation. For editorial work, check the diff and affected links. For changed instructions, also exercise commands where practical and walk through representative decisions.
- Follow the [security checklist](CONTRIBUTING.md#security-checklist) for affected boundaries. Keep market-data credentials, database passwords, and signing material out of examples, output, and review attachments.
- At handoff, report what changed, checks actually run, results, and outstanding gaps. Use repository-relative links in text intended for GitHub. For a release, follow the selected skill's verification and handoff requirements.

# Repository knowledge

The [local knowledge catalog](docs/knowledge/README.md) lists the available topics, starting with OpenAI agent building. When a task matches a topic, follow its index to the relevant passage and cite the file and heading that support your answer.

## Parallel coding agents

When drafting ArcaneQuant agent identities or assignments with `prompt-agent-identity` or `prompt-agent-task`, incorporate the corresponding instructions from [the agent team guide](docs/agents/README.md) in the generated prompt. When running a parallel coding assignment, the orchestrator and workers follow that guide. Allocate folders when an agent receives real work.
