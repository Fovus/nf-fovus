### AI usage: Send the process name to get-default-config and job create (PL3, PL4)

1 Claude Code session on `feat/pipeline-benchmark-process-routing` (PR #95), 2026-12-16 14:08 to 2026-12-16 14:56 UTC. Tokens come from the session logs and their subagents; cost uses list prices (price table 2026-11-06). Active time adds up gaps of 5 minutes or less between model calls. Only recorded sessions and their linked subagents are counted. Costs are list-price estimates, not subscription charges. Data: the JSON files in `.ai-usage\feat-pipeline-benchmark-process-routing/`.

| Phase | Agent · model · effort (calls) | Active time | Input + cache write | Cache read | Output | Est. cost |
| --- | --- | --- | --- | --- | --- | --- |
| implementation: worktree setup + PL3/PL4 code, tests and Gradle-in-Docker attempts | main · opus-5.5 · medium (61) | 33 min | 268,232 | 7,789,912 | 32,567 | $3.55 |
| other: draft PR + AI usage record | main · opus-5.5 · medium (13) | 3 min | 14,072 | 2,294,652 | 6,242 | $0.65 |
| **Total** | 74 calls | 36 min | 282,304 | 10,084,564 | 38,809 | $4.20 |

Skills (a model call belongs to the skill launched last since the person's last message; `none` is work outside any skill):

| Skill | Launches | Model calls | Active time | Est. cost | Did it help? |
| --- | --- | --- | --- | --- | --- |
| none | 0 | 66 | 34 min | $3.79 | - |
| fovus-ai-usage | 1 | 8 | 2 min | $0.42 | - |

Tools, by the tokens their results added to the context (an estimate, 4 characters a token):

| Tool | Calls | Failed | Time | Result tokens |
| --- | --- | --- | --- | --- |
| Read | 16 | 0 | 0.0 min | 21,109 |
| PowerShell | 43 | 2 | 33.2 min | 9,954 |
| Grep | 9 | 1 | 0.1 min | 4,490 |
| Edit | 15 | 0 | 0.6 min | 909 |
| Write | 6 | 0 | 0.0 min | 321 |
| Monitor | 1 | 1 | 0.1 min | 65 |
| SubagentHandback | 1 | 0 | 0.0 min | 15 |
| Skill | 1 | 0 | 0.0 min | 11 |
| ToolSearch | 1 | 0 | 0.0 min | 0 |

- Tool calls: 93, 4 failed (4%)

Why tool calls failed:

| Reason | Count | Tools | What happened |
| --- | --- | --- | --- |
| other | 4 | PowerShell (2), Grep (1), Monitor (1) | git worktree add failed on master's NTFS-invalid ':Zone.Identifier' paths (use a sparse checkout); java was missing on Windows; the Bash-backed Monitor tool could not start on this machine (poll from PowerShell instead) |
- Test runs: none
- In-session reviews: none

- Messages from the person: 1
- Loop and slash-command passes: 0
- Subagent calls: 0
- Waiting on the person: 0 min
- Times the person interrupted: 0
- Cache rewrites: 132,172 tokens in implementation
- Waste: waiting_on_tests

Notes: No JDK 21 on the machine. The first Gradle run in a Java 17 image downloaded Gradle, then failed on the Java 21 toolchain. After the approved eclipse-temurin:21-jdk pull, two parallel containers sharing one Gradle home fought over the cache lock, and the remaining run went past the 15-minute cap during the dependency fetch.

Lessons for next time:

- Window 1 spent most of its time waiting on Gradle. Check for the required JDK before writing code, ask for it up front, and never run two Gradle containers on one Gradle home at once.
