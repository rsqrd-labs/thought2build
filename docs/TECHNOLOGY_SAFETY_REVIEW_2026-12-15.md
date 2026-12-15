# Technology safety policy review — 15 December 2026

The review retains the six restrictions for newly generated stacks and the
30-day review interval. The static list provides a minimum set of exclusions.
The runtime lifecycle and package checks still apply to individual selections.

| Restriction | Evidence and decision |
| --- | --- |
| Python through 3.10 | The [Python release table](https://devguide.python.org/versions/) records end of life for 3.10 on 1 October 2026. Keep blocking this line and earlier releases. Check the remaining support window even for newer versions. |
| Node.js through 18 | The [Node.js release table](https://nodejs.org/en/about/previous-releases) lists 18 and earlier as retired. Keep the static floor. The lifecycle check also covers later retired releases such as 20, 21, 23 and 25. Prefer an active LTS line for new stacks. |
| Java through 11 | The [Oracle Java roadmap](https://www.oracle.com/java/technologies/java-se-support-roadmap.html) lists Java 11 in extended support. Keep the conservative product restriction for new applications. Vendor support depends on distribution and entitlement. |
| GPT-3 and GPT-3.5 | [OpenAI's model documentation](https://developers.openai.com/api/docs/models/gpt-3.5-turbo-instruct) describes the older Instruct model as a legacy Completions model. Keep excluding this family from new integrations. |
| Gemini 1.x | [Google's changelog](https://ai.google.dev/gemini-api/docs/changelog#09-29-2025) records the shutdown of the Gemini 1.5 Pro and Flash variants in September 2025. Retain the restriction. |
| Claude 1.x and 2.x | [Anthropic's retirement history](https://platform.claude.com/docs/en/about-claude/model-deprecations) lists these generations as retired. Retain the restriction. |

The policy continues to route package versions to OSV and runtime versions to
the lifecycle service. The high, critical and unknown severity blocks and the
730-day support window remain in place. The plan review date matches the JSON
policy. The prompt source version advances to `asdd-v2.12.1` for this metadata
change. The rendered denylist is unchanged.
