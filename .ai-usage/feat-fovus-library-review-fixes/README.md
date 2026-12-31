### AI usage: [fovus-library] Read Fovus Library inputs only on the compute node

1 Claude Code session on `feat/fovus-library-review-fixes` (PR #103), 2026-12-28 03:48 to 2026-12-28 04:06 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage/feat-fovus-library-review-fixes/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| fix: nf-fovus review fixes agent | general-purpose (nf-fovus Library review fixes) · opus-5.5 · high (78) | 18 min | 246,388 | 13,312,769 | 86,188 | $5.62 |
| **Total** | 78 calls | 18 min | 246,388 | 13,312,769 | 86,188 | $5.62 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 78 | 18 min | $5.62 | - |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Bash: cat | 11 | 0 | 0.0 min | 11,900 |
| Bash: sed | 11 | 0 | 0.1 min | 9,841 |
| Bash: grep | 9 | 1 | 0.0 min | 5,933 |
| Bash: python3 | 19 | 0 | 1.9 min | 4,688 |
| Bash: javap | 5 | 0 | 0.0 min | 3,280 |
| Bash: find | 1 | 0 | 0.0 min | 3,165 |
| Bash: which | 1 | 0 | 0.0 min | 1,587 |
| Bash: ls | 4 | 1 | 0.0 min | 1,293 |
| Read | 3 | 0 | 0.0 min | 1,152 |
| Bash: git status | 1 | 0 | 0.0 min | 823 |
| Bash: gradlew | 4 | 0 | 2.0 min | 442 |
| Bash: git log | 3 | 0 | 0.0 min | 422 |
| Write | 6 | 1 | 0.3 min | 319 |
| Agent | 1 | 0 | 0.2 min | 270 |
| Bash: git add | 1 | 0 | 0.0 min | 143 |
| 2 other tools | 3 | 0 | 0.0 min | 110 |

- Tool calls: 83, 3 failed (4%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| shell_glob | 2 | Bash: grep (1), Bash: ls (1) | `shell glob` |
| read_before_write | 1 | Write (1) | `read before write` |
- Test runs: none
- In-session reviews: none

- Messages from the person: 0
- Loop and slash-command passes: 0
- Subagent calls: 78
- Waiting on the person: 0 min
- Times the person interrupted: 0
- Waste: rework

Notes: One controller session ran the Fovus Library final-review fixes for five repos at once, each repo in its own subagent. This record counts only this repo's subagent (read from a copy of the session holding just that subagent's log). Mount mode was a second pass: the first dispatch covered direct mode only.

Lessons for next time:

- The first dispatch covered direct mode only and needed a second pass for mount mode; naming every execution mode in the brief would have done it in one.
