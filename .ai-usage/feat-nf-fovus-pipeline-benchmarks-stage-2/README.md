### AI usage: [nf-fovus-pipeline-benchmarks] nf-fovus: send the process name and the pipeline benchmark — Stage 2: every Fovus process is routed by its process name

1 Claude Code session on `feat/nf-fovus-pipeline-benchmarks-stage-2` (PR #100), 2026-12-24 06:32 to 2026-12-28 21:47 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/feat-nf-fovus-pipeline-benchmarks-stage-2/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| implementation: stage 2 lane: build, task and stage reviews, PR | fovus-ai-sdlc:implementer (Build: fix T4 r4) · opus-5.5 · high (28), main · opus-5.5 · high (18), workflow-subagent (Final review: final-review) · opus-5.5 · high (18), fovus-ai-sdlc:implementer (Build: impl T7) · sonnet-5.5 · medium (17), workflow-subagent (Build: review T8) · opus-5.5 · high (17), fovus-ai-sdlc:implementer (Build: impl T6) · sonnet-5.5 · medium (16), fovus-ai-sdlc:implementer (Final review: final-fix) · sonnet-5.5 · medium (16), workflow-subagent (Build: review T3) · opus-5.5 · high (16), fovus-ai-sdlc:implementer (Build: impl T4) · sonnet-5.5 · medium (14), fovus-ai-sdlc:implementer (Build: impl T5) · haiku-5.5 · medium (12), workflow-subagent (Build: review T6) · opus-5.5 · high (12), workflow-subagent (Build: review T4) · opus-5.5 · high (11), fovus-ai-sdlc:implementer (Build: impl T11) · haiku-5.5 · medium (10), fovus-ai-sdlc:implementer (Build: fix T11 r2) · haiku-5.5 · medium (9), fovus-ai-sdlc:implementer (Build: fix T11 r1) · haiku-5.5 · medium (8), fovus-ai-sdlc:implementer (Build: fix T11 r3) · haiku-5.5 · medium (8), fovus-ai-sdlc:implementer (Build: impl T8) · sonnet-5.5 · medium (8), workflow-subagent (Build: rereview T6 r1) · haiku-5.5 · medium (8), workflow-subagent (Build: review T5) · opus-5.5 · high (8), fovus-ai-sdlc:implementer (Build: fix T6 r1) · sonnet-5.5 · medium (7), fovus-ai-sdlc:implementer (Build: fix T7 r1) · sonnet-5.5 · medium (7), workflow-subagent (Build: resolve T4) · sonnet-5.5 · medium (7), workflow-subagent (Build: review T11) · sonnet-5.5 · medium (7), workflow-subagent (Build: review T7) · sonnet-5.5 · medium (7), fovus-ai-sdlc:implementer (Build: fix T3 r2) · sonnet-5.5 · medium (6), workflow-subagent (Build: adjudicate T5) · opus-5.5 · high (6), workflow-subagent (Build: rereview T11 r2) · haiku-5.5 · medium (6), workflow-subagent (Build: rereview T3 r1) · haiku-5.5 · medium (6), workflow-subagent (Build: rereview T7 r1) · haiku-5.5 · medium (6), workflow-subagent (Build: resolve T3) · sonnet-5.5 · medium (6), workflow-subagent (Build: resolve T5) · sonnet-5.5 · medium (6), workflow-subagent (Build: resolve T6) · sonnet-5.5 · medium (6), workflow-subagent (Build: resolve T7) · sonnet-5.5 · medium (6), workflow-subagent (Final review: final-rereview) · sonnet-5.5 · medium (6), fovus-ai-sdlc:implementer (Build: fix T11 r4) · sonnet-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T3 r1) · sonnet-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T5 r1) · haiku-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T5 r2) · haiku-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T5 r3) · haiku-5.5 · medium (5), workflow-subagent (Build: adjudicate T11) · opus-5.5 · high (5), workflow-subagent (Build: rereview T11 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T11 r3) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T11 r4) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T3 r2) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T4 r2) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T4 r3) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T4 r4) · sonnet-5.5 · medium (5), workflow-subagent (Build: rereview T5 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: resolve T11) · sonnet-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T11 r5) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T4 r1) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T4 r2) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T4 r3) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T5 r4) · sonnet-5.5 · medium (4), fovus-ai-sdlc:implementer (Build: fix T5 r5) · sonnet-5.5 · medium (4), workflow-subagent (Build: rereview T11 r5) · haiku-5.5 · medium (4), workflow-subagent (Build: rereview T4 r1) · haiku-5.5 · medium (4), workflow-subagent (Build: ledger T5) · haiku-5.5 · medium (3), workflow-subagent (Build: ledger T6) · haiku-5.5 · medium (3), workflow-subagent (Final review: gate 1) · haiku-5.5 · medium (3), workflow-subagent (Final review: gate 2) · haiku-5.5 · medium (3), workflow-subagent (Build: ledger T11) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r1 retry) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r2) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r3) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r4) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T11 r5) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T3) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T3 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T3 r2) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4 r2) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4 r2 retry) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4 r3) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T4 r4) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T5 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T6 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T7) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T7 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger final) · haiku-5.5 · medium (2), workflow-subagent (Setup: setup) · haiku-5.5 · medium (2) | 40 min | 4,090,660 | 29,441,392 | 330,455 | $14.85 |
| review: re-check against backend PR 4399 and CLI PR 549 | main · opus-5.5 · high (29) | 3 min | 150,229 | 4,704,051 | 18,564 | $2.51 |
| **Total** | 541 calls | 44 min | 4,240,889 | 34,145,443 | 349,019 | $17.36 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| fovus-implement | 0 | 512 | 40 min | $14.85 | helped: Ran the stage lane end to end: plan render, per-task build with TDD, task and stage reviews, checkpoint evidence and the stacked PR, with no human step inside the lane. |
| none | 0 | 29 | 3 min | $2.51 | - |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Read | 42 | 0 | 0.0 min | 143,797 |
| Bash: cat | 81 | 3 | 0.6 min | 134,696 |
| Bash: sed | 48 | 0 | 1.1 min | 56,559 |
| Bash: grep | 75 | 4 | 1.0 min | 50,944 |
| Bash: git show | 32 | 0 | 0.2 min | 34,057 |
| Bash: awk | 33 | 0 | 0.1 min | 28,516 |
| Bash: git log | 14 | 1 | 0.0 min | 20,195 |
| Bash: git status | 14 | 2 | 0.0 min | 18,784 |
| Bash: git rev-parse | 15 | 2 | 0.2 min | 11,562 |
| Bash: python3 | 58 | 0 | 4.9 min | 10,008 |
| Bash: bash | 18 | 1 | 0.2 min | 8,375 |
| Bash: ls | 9 | 1 | 0.0 min | 6,949 |
| Bash: find | 7 | 0 | 0.0 min | 6,298 |
| Bash: tail | 2 | 0 | 0.0 min | 4,288 |
| Bash: git grep | 5 | 1 | 0.0 min | 2,687 |
| 27 other tools | 137 | 8 | 2.9 min | 12,381 |

- Tool calls: 590, 23 failed (4%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| shell_glob | 8 | Bash: grep (3), Bash: git rev-parse (2), Bash: git grep (1), Bash: git diff (1), Bash: timeout (1) | zsh expanded unquoted patterns such as --include=*.groovy or a ref with * before the command saw them; quote every pattern argument. |
| file_not_found | 6 | Bash: cat (2), Bash: git status (2), Bash: git log (1), Bash: ls (1) | Commands read record or worktree paths that were guessed, or read before the file existed; list the folder first or take the path from the ledger. |
| other | 6 | mcp__ccd_session__dismiss_task (2), Bash: cat (1), Bash: grep (1), Bash: bash (1), Edit (1) | The first two Workflow launches passed the lane script by a path outside the session's readable folders and were refused; pass a path the tool returned or one under the working directory. The rest were one-offs, such as dismissing a task card that had already started. |
| shell_syntax | 3 | Bash: git add (2), Bash: git fetch (1) | zsh read $VAR:a as a path modifier, and an unquoted :(exclude) pathspec broke git add; write ${VAR} and quote pathspecs. |
- Test runs: none
- In-session reviews: none

- Messages from the person: 1
- Loop and slash-command passes: 0
- Subagent calls: 494
- Waiting on the person: 0 min
- Times the person interrupted: 0

Notes: Stage 1's lane window also holds the pre-flight scans of stages 2 and 3, because all three ran at the start of the run. The 28 Dec windows are shared with the other stage records of this feature; a sum across folders counts them once.

Lessons for next time:

- Opus seats cost $9.36 of the $14.85 stage 2 lane while 47 haiku seats cost $0.42. Keeping opus to the hard-task reviewer only, as the overnight profile does, would cut the lane by about half.
