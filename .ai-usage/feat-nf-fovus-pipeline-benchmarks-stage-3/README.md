### AI usage: [nf-fovus-pipeline-benchmarks] nf-fovus: send the process name and the pipeline benchmark — Stage 3: a rerun with a changed benchmark updates the pipeline

1 Claude Code session on `feat/nf-fovus-pipeline-benchmarks-stage-3` (PR #102), 2026-12-24 07:12 to 2026-12-28 22:06 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/feat-nf-fovus-pipeline-benchmarks-stage-3/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| implementation: stage 3 lane: build, task and stage reviews, PR | fovus-ai-sdlc:implementer (Build: impl T9) · opus-5.5 · high (24), workflow-subagent (Final review: final-review) · opus-5.5 · high (20), fovus-ai-sdlc:implementer (Build: fix T9 r1) · opus-5.5 · high (17), main · opus-5.5 · high (14), fovus-ai-sdlc:implementer (Build: fix T9 r2) · opus-5.5 · high (12), fovus-ai-sdlc:implementer (Build: impl T12) · haiku-5.5 · medium (12), workflow-subagent (Build: review T9) · opus-5.5 · high (11), fovus-ai-sdlc:implementer (Build: fix T9 r4) · opus-5.5 · high (10), fovus-ai-sdlc:implementer (Final review: final-fix) · sonnet-5.5 · medium (10), fovus-ai-sdlc:implementer (Build: fix T12 r1) · haiku-5.5 · medium (9), fovus-ai-sdlc:implementer (Build: fix T9 r3) · opus-5.5 · high (9), fovus-ai-sdlc:implementer (Build: fix T9 r5) · opus-5.5 · high (7), workflow-subagent (Build: adjudicate T9) · opus-5.5 · high (7), workflow-subagent (Final review: final-rereview) · sonnet-5.5 · medium (7), workflow-subagent (Build: rereview T12 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: rereview T9 r1) · haiku-5.5 · medium (5), workflow-subagent (Build: resolve T12) · sonnet-5.5 · medium (5), workflow-subagent (Build: resolve T8) · sonnet-5.5 · medium (5), workflow-subagent (Build: resolve T9) · sonnet-5.5 · medium (5), workflow-subagent (Build: review T12) · sonnet-5.5 · medium (5), fovus-ai-sdlc:implementer (Build: fix T8 r1) · sonnet-5.5 · medium (4), workflow-subagent (Build: rereview T8 r1) · haiku-5.5 · medium (4), workflow-subagent (Build: ledger final) · haiku-5.5 · medium (3), workflow-subagent (Final review: gate 1) · haiku-5.5 · medium (3), workflow-subagent (Final review: gate 2) · haiku-5.5 · medium (3), workflow-subagent (Build: ledger T12) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T12 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T8) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T8 r1) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T9) · haiku-5.5 · medium (2), workflow-subagent (Build: ledger T9 r1) · haiku-5.5 · medium (2) | 19 min | 1,697,996 | 14,262,236 | 140,942 | $8.43 |
| review: re-check against backend PR 4399 and CLI PR 549 | main · opus-5.5 · high (29) | 3 min | 150,229 | 4,704,051 | 18,564 | $2.51 |
| fix: CLI floor 2.0.78 and benchmark comparison fix, restack, docs | main · opus-5.5 · high (56) | 9 min | 95,687 | 13,622,278 | 38,451 | $4.26 |
| **Total** | 313 calls | 32 min | 1,943,912 | 32,588,565 | 197,957 | $15.20 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| fovus-implement | 0 | 228 | 19 min | $8.43 | helped: Ran the stage lane end to end: plan render, per-task build with TDD, task and stage reviews, checkpoint evidence and the stacked PR, with no human step inside the lane. |
| none | 0 | 85 | 13 min | $6.77 | - |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Bash: cat | 54 | 0 | 0.3 min | 114,287 |
| Bash: sed | 38 | 2 | 0.3 min | 44,052 |
| Read | 17 | 0 | 0.0 min | 21,782 |
| Bash: grep | 37 | 2 | 0.2 min | 15,495 |
| Bash: git log | 4 | 0 | 0.0 min | 13,010 |
| Bash: git show | 16 | 1 | 0.0 min | 12,849 |
| Bash: git status | 7 | 0 | 0.0 min | 8,936 |
| Bash: tail | 2 | 0 | 0.0 min | 8,223 |
| Bash: awk | 12 | 0 | 0.0 min | 7,071 |
| Bash: python3 | 34 | 2 | 2.5 min | 5,522 |
| Bash: bash | 5 | 0 | 0.0 min | 5,472 |
| Bash: git rev-parse | 6 | 0 | 0.0 min | 4,721 |
| Bash: ls | 7 | 0 | 0.0 min | 4,695 |
| Edit | 15 | 0 | 0.9 min | 3,351 |
| Bash: find | 1 | 0 | 0.0 min | 3,091 |
| 29 other tools | 86 | 2 | 4.4 min | 17,234 |

- Tool calls: 341, 9 failed (3%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| file_not_found | 3 | Bash: sed (1), Bash: grep (1), Bash: python3 (1) | Commands read record or worktree paths that were guessed, or read before the file existed; list the folder first or take the path from the ledger. |
| other | 3 | Bash: sed (1), Bash: git show (1), Bash: python3 (1) | The first two Workflow launches passed the lane script by a path outside the session's readable folders and were refused; pass a path the tool returned or one under the working directory. The rest were one-offs, such as dismissing a task card that had already started. |
| shell_glob | 2 | Bash: grep (1), Bash: ls-files (1) | zsh expanded unquoted patterns such as --include=*.groovy or a ref with * before the command saw them; quote every pattern argument. |
| shell_syntax | 1 | Bash: git fetch (1) | zsh read $VAR:a as a path modifier, and an unquoted :(exclude) pathspec broke git add; write ${VAR} and quote pathspecs. |
- Test runs: none
- In-session reviews: none

- Messages from the person: 2
- Loop and slash-command passes: 0
- Subagent calls: 214
- Waiting on the person: 10 min
- Times the person interrupted: 0
- Waste: rework

Notes: Stage 1's lane window also holds the pre-flight scans of stages 2 and 3, because all three ran at the start of the run. The 28 Dec windows are shared with the other stage records of this feature; a sum across folders counts them once.

Lessons for next time:

- The 28 Dec re-check and fix windows cost $6.77 to correct two assumptions the design made about the backend: the CLI release number and the qualifiedReference format. Checking a real pipeline get reply from the backend PR before the plan would have caught both.
