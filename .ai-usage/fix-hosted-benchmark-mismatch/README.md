### AI usage: Warn when a hosted run's config names another benchmark or preset

1 Claude Code session on `fix/hosted-benchmark-mismatch` (PR #106), 2026-12-31 17:45 to 2027-01-01 20:41 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/fix-hosted-benchmark-mismatch/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| requirements: benchmark precedence questions and Slack decisions | main · opus-5.6 · medium (44) | 12 min | 268,954 | 9,760,878 | 29,797 | n/a |
| implementation: hosted mismatch error with tests | main · opus-5.6 · medium (13) | 5 min | 44,201 | 4,480,322 | 15,278 | n/a |
| other: commit, PR and design check | main · opus-5.6 · medium (10) | 1 min | 143,656 | 1,836,454 | 7,599 | n/a |
| requirements: questions about the PR, release version and the changed decision | main · opus-5.6 · medium (32) | 11 min | 166,337 | 5,431,435 | 18,033 | n/a |
| implementation: error replaced by warnings, old names and presets | main · opus-5.6 · medium (9) | 3 min | 75,314 | 1,941,781 | 18,682 | n/a |
| other: commit and PR update | main · opus-5.6 · medium (2) | 0 min | 10,402 | 510,965 | 2,248 | n/a |
| **Total** | 110 calls | 33 min | 708,864 | 23,961,835 | 91,637 | n/a |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 89 | 27 min | n/a | - |
| test-driven-development | 1 | 12 | 5 min | n/a | helped: Failing tests came first; the real Nextflow check then found a missing FAILED status, which got its own failing test. |
| fovus-ai-usage | 1 | 9 | 1 min | n/a | neutral: Wrote this record. |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Bash: git show | 17 | 1 | 0.5 min | 61,454 |
| Bash: git grep | 12 | 1 | 0.4 min | 27,613 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_file | 6 | 0 | 0.2 min | 15,978 |
| Bash: git fetch | 9 | 1 | 0.7 min | 14,748 |
| Bash: sed | 4 | 0 | 0.1 min | 13,641 |
| Bash: m(){ | 3 | 0 | 0.1 min | 12,257 |
| Bash: cat | 7 | 0 | 0.7 min | 10,532 |
| Bash: git status | 3 | 0 | 0.2 min | 9,567 |
| Bash: gh pr | 7 | 2 | 0.3 min | 8,943 |
| Bash: python3 | 6 | 0 | 1.8 min | 8,886 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_thread | 9 | 0 | 0.2 min | 8,291 |
| Bash: git diff | 1 | 0 | 0.1 min | 6,656 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_channel | 8 | 0 | 0.1 min | 5,765 |
| Bash: git ls-tree | 1 | 0 | 0.0 min | 3,946 |
| Bash: grep | 2 | 0 | 0.0 min | 3,522 |
| 16 other tools | 60 | 1 | 2.5 min | 12,900 |

- Tool calls: 155, 6 failed (4%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| shell_glob | 3 | Bash: git grep (1), Bash: git fetch (1), Bash: head (1) | zsh expanded unquoted file patterns and revision paths; quote the whole argument and put variables in braces. |
| other | 2 | Bash: gh pr (2) | Two GitHub CLI calls failed; the log keeps no category for the cause. |
| shell_syntax | 1 | Bash: git show (1) | zsh read a letter after a revision variable and colon as a modifier; write the variable in braces. |
- Test runs: none
- In-session reviews: none

- Messages from the person: 24
- Loop and slash-command passes: 0
- Subagent calls: 0
- Waiting on the person: 134 min
- Times the person interrupted: 0
- Cache rewrites: 109,945 tokens in other
- Waste: cache_rewrite, rework

Notes: Most of the requirements window answered questions and reviewed a related server PR, not only this change. Cost is empty because the price table has no entry for this model.

Lessons for next time:

- The error was built from a chat decision that changed twice within a day, so it was replaced by a warning. Wait for the decided design before building a behavior that the team is still discussing.
