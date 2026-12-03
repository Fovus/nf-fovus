### AI usage: Keep polling a task Fovus has no record of yet, instead of aborting the run

1 Claude Code session on `fix-task-status-not-found` (PR #91), 2026-12-03 17:56 to 2026-12-03 18:42 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/fix-task-status-not-found/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| other: evaluate handoff + Nextflow executor survey | general-purpose (Survey Nextflow executor edge cases) · opus-5.5 · high (46), main · opus-5.5 · high (16) | 4 min | 142,865 | 4,011,999 | 30,704 | $2.13 |
| plan: plan + Codex plan review | main · opus-5.5 · high (19) | 3 min | 87,397 | 1,827,499 | 13,134 | $1.07 |
| implementation: TDD: status clients + handler | main · opus-5.5 · high (22) | 10 min | 51,297 | 3,085,740 | 32,659 | $1.53 |
| review: review round 1 (four specialists + coordinator) + end-to-end harness | main · opus-5.5 · high (33), fovus-ai-sdlc:coordinator (Coordinate four review reports) · opus-5.5 · high (19), fovus-ai-sdlc:reviewer (Security review of fix branch) · opus-5.5 · high (7), fovus-ai-sdlc:reviewer (Correctness review of fix branch) · opus-5.5 · high (5), fovus-ai-sdlc:reviewer (Spec review of fix branch) · sonnet-5.5 · medium (3), fovus-ai-sdlc:reviewer (Standards review of fix branch) · sonnet-5.5 · medium (2) | 7 min | 265,251 | 7,252,201 | 68,149 | $3.90 |
| fix: review fixes round 1 | main · opus-5.5 · high (15) | 3 min | 33,350 | 3,568,531 | 21,949 | $1.32 |
| review: review rounds 2-3 + exit-file fix + final end-to-end | main · opus-5.5 · high (23), fovus-ai-sdlc:reviewer (Round 2 correctness review) · opus-5.5 · high (8), fovus-ai-sdlc:reviewer (Round 3 correctness review) · opus-5.5 · high (6), fovus-ai-sdlc:reviewer (Round 2 security review) · opus-5.5 · high (5), fovus-ai-sdlc:reviewer (Round 3 spec review) · sonnet-5.5 · medium (4), fovus-ai-sdlc:reviewer (Round 3 standards review) · sonnet-5.5 · medium (3), fovus-ai-sdlc:reviewer (Round 2 spec review) · sonnet-5.5 · medium (2), fovus-ai-sdlc:reviewer (Round 2 standards review) · sonnet-5.5 · medium (2) | 6 min | 318,849 | 7,038,842 | 32,108 | $3.25 |
| other: AI usage record + open PR | main · opus-5.5 · high (11) | 6 min | 13,038 | 3,234,000 | 6,404 | $0.84 |
| **Total** | 251 calls | 39 min | 912,047 | 30,018,812 | 205,107 | $14.03 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| fovus-review | 1 | 137 | 16 min | $8.46 | helped: The largest cost; found the missing reason for a Completed job with no exit code, and round 2 caught that a round-1 change could pass a task whose outputs were still uploading |
| using-git-worktrees | 1 | 60 | 4 min | $1.99 | helped: Isolated the fix from the person's work-in-progress branch; its cost here is mostly the evaluation and planning that followed it in the same window |
| test-driven-development | 1 | 20 | 6 min | $1.45 | helped: Every new behaviour test was seen failing first, including on the previous commit during the fix rounds |
| none | 0 | 23 | 3 min | $1.29 | - |
| fovus-ai-usage | 1 | 11 | 6 min | $0.84 | neutral: Bookkeeping only |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Read | 20 | 0 | 0.0 min | 165,995 |
| Bash: sed | 34 | 0 | 0.2 min | 33,190 |
| Bash: grep | 30 | 2 | 0.1 min | 11,388 |
| Bash: cat | 15 | 0 | 0.1 min | 10,184 |
| Bash: git show | 9 | 1 | 0.1 min | 8,945 |
| Bash: git log | 10 | 2 | 0.1 min | 7,564 |
| Bash: git diff | 6 | 0 | 0.0 min | 4,798 |
| Bash: ls | 10 | 1 | 0.0 min | 4,216 |
| Agent | 13 | 0 | 0.6 min | 3,484 |
| Bash: git grep | 4 | 0 | 0.0 min | 3,362 |
| Bash: wc | 4 | 0 | 0.0 min | 3,127 |
| Edit | 45 | 0 | 3.3 min | 2,200 |
| Bash: head | 5 | 2 | 0.0 min | 1,463 |
| Bash: gradlew | 13 | 1 | 3.2 min | 1,457 |
| Bash: gh pr | 3 | 1 | 0.1 min | 1,373 |
| 31 other tools | 89 | 5 | 2.7 min | 8,239 |

- Tool calls: 310, 15 failed (5%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| outside_worktree | 8 | Bash: git log (2), Bash: git show (1), Bash: gradlew (1), Bash: python3 (1), Bash: mkdir (1), Bash: git clone (1), Bash: modules-2 (1) | The worktree sandbox refused compound commands that mixed cd or git with other steps; run git as its own plain command from the worktree root |
| shell_glob | 4 | Bash: grep (2), Bash: ls (1), Bash: head (1) | grep --include=*.groovy unquoted: zsh expands the glob and fails with no matches; quote the pattern or drop --include |
| other | 2 | Bash: gh pr (1), Bash: which (1) | Running Nextflow's jar directly needs the launcher's --add-opens flags, and a grep with no output returned exit 1 after a passing test run |
| file_not_found | 1 | Bash: head (1) | Checked for a standards file the repo has never had; the review then used CLAUDE.md as the person chose |
- Test runs: none
- In-session reviews: none

- Messages from the person: 3
- Loop and slash-command passes: 0
- Subagent calls: 112
- Waiting on the person: 9 min
- Times the person interrupted: 0
- Waste: rework

Notes: End-to-end testing ran in the background alongside the review windows, so its time sits in those rows. The worktree sandbox refused compound shell commands that mixed git with other steps, which cost several retries split into single commands.

Lessons for next time:

- Review fixes round 1 (window 5) added 'read the exit file before failing' to answer a correctness concern, and round 2 had to reverse it because Fovus uploads .exitcode with the outputs. When a fix touches when a result is trusted, check how the platform writes that file before changing it.
- The fake-CLI end-to-end test (window 4) reproduced the incident (master aborted at 71 s) without touching any shared environment; build such a harness early for plugin bugs that depend on platform timing.
