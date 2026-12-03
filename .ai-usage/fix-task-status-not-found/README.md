### AI usage: Keep polling a task Fovus has no record of yet, instead of aborting the run

1 Claude Code session on `fix-task-status-not-found` (PR #91), 2026-12-03 17:56 to 2026-12-03 19:44 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/fix-task-status-not-found/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| other: evaluate handoff + Nextflow executor survey | general-purpose (Survey Nextflow executor edge cases) · opus-5.5 · high (46), main · opus-5.5 · high (16) | 4 min | 142,865 | 4,011,999 | 30,704 | $2.13 |
| plan: plan + Codex plan review | main · opus-5.5 · high (19) | 3 min | 87,397 | 1,827,499 | 13,134 | $1.07 |
| implementation: TDD: status clients + handler | main · opus-5.5 · high (22) | 10 min | 51,297 | 3,085,740 | 32,659 | $1.53 |
| review: review round 1 (four specialists + coordinator) + end-to-end harness | main · opus-5.5 · high (33), fovus-ai-sdlc:coordinator (Coordinate four review reports) · opus-5.5 · high (19), fovus-ai-sdlc:reviewer (Security review of fix branch) · opus-5.5 · high (7), fovus-ai-sdlc:reviewer (Correctness review of fix branch) · opus-5.5 · high (5), fovus-ai-sdlc:reviewer (Spec review of fix branch) · sonnet-5.5 · medium (3), fovus-ai-sdlc:reviewer (Standards review of fix branch) · sonnet-5.5 · medium (2) | 7 min | 265,251 | 7,252,201 | 68,149 | $3.90 |
| fix: review fixes round 1 | main · opus-5.5 · high (15) | 3 min | 33,350 | 3,568,531 | 21,949 | $1.32 |
| review: review rounds 2-3 + exit-file fix + final end-to-end | main · opus-5.5 · high (23), fovus-ai-sdlc:reviewer (Round 2 correctness review) · opus-5.5 · high (8), fovus-ai-sdlc:reviewer (Round 3 correctness review) · opus-5.5 · high (6), fovus-ai-sdlc:reviewer (Round 2 security review) · opus-5.5 · high (5), fovus-ai-sdlc:reviewer (Round 3 spec review) · sonnet-5.5 · medium (4), fovus-ai-sdlc:reviewer (Round 3 standards review) · sonnet-5.5 · medium (3), fovus-ai-sdlc:reviewer (Round 2 spec review) · sonnet-5.5 · medium (2), fovus-ai-sdlc:reviewer (Round 2 standards review) · sonnet-5.5 · medium (2) | 6 min | 318,849 | 7,038,842 | 32,108 | $3.25 |
| other: AI usage record + open PR | main · opus-5.5 · high (14) | 6 min | 17,764 | 4,139,778 | 8,249 | $1.08 |
| testing: PR questions + two lifecycle tests | main · opus-5.5 · high (11) | 2 min | 929,222 | 2,492,718 | 10,611 | $5.36 |
| implementation: typed status refactor + regression fix | main · opus-5.5 · high (18), fovus-ai-sdlc:reviewer (Review the typed refactor) · opus-5.5 · high (7) | 6 min | 109,147 | 6,414,592 | 34,993 | $2.53 |
| review: review round 4 + CLI outage end-to-end | main · opus-5.5 · high (33), fovus-ai-sdlc:coordinator (Round 4 review coordinator) · opus-5.5 · high (9), fovus-ai-sdlc:reviewer (Round 4 security review) · opus-5.5 · high (7), fovus-ai-sdlc:reviewer (Round 4 correctness review) · opus-5.5 · high (4), fovus-ai-sdlc:reviewer (Round 4 spec review) · sonnet-5.5 · medium (2), fovus-ai-sdlc:reviewer (Round 4 standards review) · sonnet-5.5 · medium (2) | 6 min | 408,364 | 5,192,647 | 46,191 | $3.77 |
| other: AI usage record + PR update | main · opus-5.5 · high (8) | 0 min | 7,892 | 928,070 | 3,364 | $0.29 |
| **Total** | 355 calls | 55 min | 2,371,398 | 45,952,617 | 302,111 | $26.21 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 124 | 18 min | $13.23 | - |
| fovus-review | 1 | 137 | 16 min | $8.46 | helped: The largest cost; found the missing reason for a Completed job with no exit code, and round 2 caught that a round-1 change could pass a task whose outputs were still uploading |
| using-git-worktrees | 1 | 60 | 4 min | $1.99 | helped: Isolated the fix from the person's work-in-progress branch; its cost here is mostly the evaluation and planning that followed it in the same window |
| test-driven-development | 1 | 20 | 6 min | $1.45 | helped: Every new behaviour test was seen failing first, including on the previous commit during the fix rounds |
| fovus-ai-usage | 1 | 14 | 6 min | $1.08 | neutral: Bookkeeping only |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Read | 34 | 0 | 0.1 min | 262,267 |
| Bash: sed | 39 | 0 | 0.2 min | 36,948 |
| Bash: grep | 40 | 2 | 0.2 min | 13,807 |
| Bash: git diff | 15 | 0 | 0.2 min | 13,663 |
| Bash: cat | 22 | 1 | 0.1 min | 13,301 |
| Bash: git show | 12 | 3 | 0.1 min | 11,006 |
| Bash: git log | 12 | 2 | 0.1 min | 7,966 |
| Agent | 19 | 0 | 0.8 min | 5,092 |
| Bash: git <worktree> | 5 | 0 | 0.0 min | 4,854 |
| Bash: ls | 10 | 1 | 0.0 min | 4,216 |
| Edit | 74 | 2 | 5.0 min | 3,572 |
| Bash: git grep | 5 | 0 | 0.0 min | 3,404 |
| Bash: wc | 6 | 0 | 0.0 min | 3,322 |
| Bash: python3 | 9 | 1 | 0.1 min | 2,747 |
| Bash: gradlew | 25 | 1 | 7.4 min | 1,920 |
| 33 other tools | 128 | 7 | 3.8 min | 11,500 |

- Tool calls: 455, 20 failed (4%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| outside_worktree | 11 | Bash: git show (3), Bash: git log (2), Bash: cat (1), Bash: python3 (1), Bash: gradlew (1), Bash: mkdir (1), Bash: git clone (1), Bash: modules-2 (1) | The worktree sandbox refused compound commands that mixed cd or git with other steps; run git as its own plain command from the worktree root |
| shell_glob | 4 | Bash: grep (2), Bash: ls (1), Bash: head (1) | grep --include=*.groovy unquoted: zsh expands the glob and fails with no matches; quote the pattern or drop --include |
| read_before_write | 2 | Edit (2) | `read before write` |
| other | 2 | Bash: gh pr (1), Bash: which (1) | Running Nextflow's jar directly needs the launcher's --add-opens flags, and a grep with no output returned exit 1 after a passing test run |
| file_not_found | 1 | Bash: head (1) | Checked for a standards file the repo has never had; the review then used CLAUDE.md as the person chose |
- Test runs: none
- In-session reviews: none

- Messages from the person: 8
- Loop and slash-command passes: 0
- Subagent calls: 143
- Waiting on the person: 47 min
- Times the person interrupted: 0
- Cache rewrites: 305,151 tokens in testing, 306,261 tokens in testing, 309,579 tokens in testing, 104,262 tokens in review
- Waste: cache_rewrite, rework

Notes: The first usage record carried an absolute local path in a tool label; review round 4 caught it and the rerun redacts it. End-to-end testing ran in the background alongside the review windows, so its time sits in those rows. The worktree sandbox refused compound shell commands that mixed git with other steps, which cost several retries split into single commands.

Lessons for next time:

- Review fixes round 1 (window 5) added 'read the exit file before failing' to answer a correctness concern, and round 2 had to reverse it because Fovus uploads .exitcode with the outputs. When a fix touches when a result is trusted, check how the platform writes that file before changing it.
- PR questions + two lifecycle tests (window 8) cost $5.36 for 2 active minutes: three rewrites of a ~300k-token context after the cache expired between the person's messages. Hand a long-running session's follow-ups to a smaller fresh session, or compact before a long pause.
- The typed status refactor (window 9) changed no behaviour on purpose, yet dropped the task's output files on one failure path; a single reviewer on the refactor caught it before the full round. Review behaviour-preserving refactors against the commit before them, not only against the plan.
- The fake-CLI end-to-end test (window 4) reproduced the incident (master aborted at 71 s) without touching any shared environment; build such a harness early for plugin bugs that depend on platform timing.
