### AI usage: Stop a hosted run whose config names another benchmark

1 Claude Code session on `fix/hosted-benchmark-mismatch` (PR #106), 2026-12-31 17:45 to 2026-12-31 20:59 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/fix-hosted-benchmark-mismatch/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| requirements: benchmark precedence questions and Slack decisions | main · opus-5.6 · medium (44) | 12 min | 268,954 | 9,760,878 | 29,797 | n/a |
| implementation: hosted mismatch error with tests | main · opus-5.6 · medium (13) | 5 min | 44,201 | 4,480,322 | 15,278 | n/a |
| other: commit, PR and design check | main · opus-5.6 · medium (7) | 1 min | 134,162 | 1,265,248 | 4,827 | n/a |
| **Total** | 64 calls | 18 min | 447,317 | 15,506,448 | 49,902 | n/a |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 46 | 12 min | n/a | - |
| test-driven-development | 1 | 12 | 5 min | n/a | helped: Failing tests came first; the real Nextflow check then found a missing FAILED status, which got its own failing test. |
| fovus-ai-usage | 1 | 6 | 1 min | n/a | neutral: Wrote this record. |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Bash: git show | 11 | 0 | 0.2 min | 44,531 |
| Bash: git grep | 7 | 0 | 0.2 min | 17,041 |
| Bash: m(){ | 3 | 0 | 0.1 min | 12,257 |
| Bash: git fetch | 7 | 1 | 0.6 min | 12,130 |
| Bash: cat | 5 | 0 | 0.6 min | 8,554 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_file | 3 | 0 | 0.1 min | 6,989 |
| Bash: gh pr | 6 | 2 | 0.3 min | 6,926 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_channel | 7 | 0 | 0.1 min | 5,738 |
| Bash: sed | 1 | 0 | 0.0 min | 5,315 |
| mcp__3c52faa3-05d8-466a-85ea-e50d976f0a69__slack_read_thread | 7 | 0 | 0.1 min | 5,275 |
| Bash: git ls-tree | 1 | 0 | 0.0 min | 3,946 |
| Bash: python3 | 3 | 0 | 0.9 min | 3,002 |
| Bash: git status | 1 | 0 | 0.0 min | 2,184 |
| Bash: find | 1 | 0 | 0.1 min | 1,938 |
| Bash: git tag | 1 | 0 | 0.1 min | 1,321 |
| 10 other tools | 37 | 0 | 2.1 min | 3,139 |

- Tool calls: 101, 3 failed (3%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| other | 2 | Bash: gh pr (2) | Two GitHub CLI calls failed; the log keeps no category for the cause. |
| shell_glob | 1 | Bash: git fetch (1) | zsh expanded part of an unquoted revision and path; put the variable in braces and quote the whole argument. |
- Test runs: none
- In-session reviews: none

- Messages from the person: 12
- Loop and slash-command passes: 0
- Subagent calls: 0
- Waiting on the person: 100 min
- Times the person interrupted: 0
- Cache rewrites: 109,945 tokens in other
- Waste: cache_rewrite

Notes: Most of the requirements window answered questions and reviewed a related server PR, not only this change. Cost is empty because the price table has no entry for this model.

Lessons for next time:

- The design was published about 30 minutes after implementation began and asks for tokens, preset checks and alias matching that this PR lacks. Ask whether a design is coming before building from a chat decision.
