### AI usage: [nf-fovus-pipeline-benchmarks] nf-fovus: send the process name and the pipeline benchmark — Stage 1: a run names its pipeline benchmark and stops on an old CLI

1 Claude Code session on `feat/nf-fovus-pipeline-benchmarks-stage-1` (PR #99), 2026-12-24 06:06 to 2026-12-28 22:06 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/feat-nf-fovus-pipeline-benchmarks-stage-1/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| implementation: stage 1 lane: pre-flight of all stages, build, task and stage reviews, PR | main · opus-5.5 · high (69), workflow-subagent (Final review: final-review) · opus-5.5 · high (27), fovus-ai-sdlc:implementer (Build: impl T3) · sonnet-5.5 · medium (23), fovus-ai-sdlc:implementer (Build: impl T2) · sonnet-5.5 · medium (17), general-purpose (Pre-flight scan stage 2) · sonnet-5.5 · medium (13), fovus-ai-sdlc:implementer (Build: fix T1 r5) · opus-5.5 · high (11), fovus-ai-sdlc:implementer (Build: impl T1) · sonnet-5.5 · medium (11), fovus-ai-sdlc:implementer (Build: impl T10) · haiku-5.5 · medium (10), workflow-subagent (Build: review T1) · opus-5.5 · high (10), fovus-ai-sdlc:implementer (Build: fix T1 r4) · opus-5.5 · high (9), workflow-subagent (Build: resolve T1) · sonnet-5.5 · medium (8), workflow-subagent (Build: resolve T10) · sonnet-5.5 · medium (8), workflow-subagent (Build: review T2) · opus-5.5 · high (8), workflow-subagent (Build: adjudicate T1) · opus-5.5 · high (7), fovus-ai-sdlc:implementer (Final review: final-fix) · sonnet-5.5 · medium (6), general-purpose (Pre-flight scan stage 3) · sonnet-5.5 · medium (6), fovus-ai-sdlc:implementer (Build: fix T1 r1) · sonnet-5.5 · medium (5), general-purpose (Pre-flight scan stage 1) · sonnet-5.5 · medium (5), workflow-subagent (Build: rereview T1 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T2 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: resolve T2) · sonnet-5.5 · medium (5), workflow-subagent (Final review: final-rereview) · haiku-5.5 · medium (5), workflow-subagent (Setup: setup) · haiku-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T1 r2) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T2 r1) · sonnet-5.5 · medium (4), workflow-subagent (Build: review T10) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T1 r3) · sonnet-5.5 · medium (3), workflow-subagent (Final review: gate 1) · haiku-5.5 · medium (3), workflow-subagent (Final review: gate 2) · haiku-5.5 · medium (3), workflow-subagent (Build: ledger T1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T1 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T10) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T2) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T2 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger final) · haiku-5.5 · medium (2) | 28 min | 2,498,874 | 31,560,369 | 241,329 | $16.08 |
| review: re-check against backend PR 4399 and CLI PR 549 | main · opus-5.5 · high (29) | 3 min | 150,229 | 4,704,051 | 18,564 | $2.51 |
| fix: CLI floor 2.0.78 and benchmark comparison fix, restack, docs | main · opus-5.5 · high (56) | 9 min | 95,687 | 13,622,278 | 38,451 | $4.26 |
| **Total** | 396 calls | 40 min | 2,744,790 | 49,886,698 | 298,344 | $22.85 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| fovus-implement | 1 | 311 | 28 min | $16.08 | helped: Ran the stage lane end to end: plan render, per-task build with TDD, task and stage reviews, checkpoint evidence and the stacked PR, with no human step inside the lane. |
| none | 0 | 85 | 13 min | $6.77 | - |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Read | 25 | 0 | 0.0 min | 96,098 |
| Bash: cat | 44 | 3 | 0.5 min | 81,157 |
| Bash: sed | 55 | 1 | 1.5 min | 57,133 |
| Bash: grep | 55 | 2 | 1.0 min | 32,760 |
| Bash: awk | 19 | 0 | 0.0 min | 25,699 |
| Bash: git log | 9 | 0 | 0.0 min | 20,637 |
| Bash: git show | 19 | 0 | 0.1 min | 16,294 |
| Bash: python3 | 51 | 1 | 3.3 min | 11,276 |
| Bash: ls | 13 | 1 | 1.2 min | 6,262 |
| Bash: git rev-parse | 9 | 1 | 0.1 min | 6,208 |
| Bash: git status | 3 | 0 | 0.0 min | 3,688 |
| Edit | 16 | 0 | 0.8 min | 3,516 |
| Bash: git diff | 2 | 0 | 0.0 min | 3,395 |
| Bash: git grep | 5 | 0 | 0.0 min | 3,229 |
| Bash: bash | 6 | 0 | 0.1 min | 2,970 |
| 36 other tools | 105 | 4 | 5.4 min | 16,021 |

- Tool calls: 436, 13 failed (3%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| other | 4 | Workflow (2), Bash: sed (1), Bash: python3 (1) | The first two Workflow launches passed the lane script by a path outside the session's readable folders and were refused; pass a path the tool returned or one under the working directory. The rest were one-offs, such as dismissing a task card that had already started. |
| shell_syntax | 3 | Bash: cat (1), Bash: grep (1), Bash: git fetch (1) | zsh read $VAR:a as a path modifier, and an unquoted :(exclude) pathspec broke git add; write ${VAR} and quote pathspecs. |
| file_not_found | 3 | Bash: cat (1), Bash: git rev-parse (1), Bash: git fetch (1) | Commands read record or worktree paths that were guessed, or read before the file existed; list the folder first or take the path from the ledger. |
| shell_glob | 2 | Bash: cat (1), Bash: grep (1) | zsh expanded unquoted patterns such as --include=*.groovy or a ref with * before the command saw them; quote every pattern argument. |
| code_error | 1 | Bash: ls (1) | An ls of a path that did not exist yet failed inside a chained command; check that the folder exists before listing it. |
- Test runs: none
- In-session reviews: none

- Messages from the person: 2
- Loop and slash-command passes: 0
- Subagent calls: 242
- Waiting on the person: 10 min
- Times the person interrupted: 0
- Cache rewrites: 136,789 tokens in implementation
- Waste: rework

Notes: Stage 1's lane window also holds the pre-flight scans of stages 2 and 3, because all three ran at the start of the run. The 28 Dec windows are shared with the other stage records of this feature; a sum across folders counts them once.

Lessons for next time:

- Opus seats cost $11.73 of the $16.08 stage 1 lane, $7.11 of it the coordinating session holding all three pre-flights. A smaller lane coordinator, or the overnight profile's sonnet seats, would cut most of it.
- The 28 Dec re-check and fix windows cost $6.77 to correct two assumptions the design made about the backend: the CLI release number and the qualifiedReference format. Checking a real pipeline get reply from the backend PR before the plan would have caught both.
