# AntiGem changelog

Every change in every AntiGem release, newest first: the stable releases and the betas before them (marked *beta*).
This file is made from the history of `version.json` by `scripts/changelog_history.py` after each release: don't
edit it by hand.

For what the app can do today, see the [README](README.md) and the [docs](https://antigem.github.io/docs/). The whole
documentation as one text file, for AI tools: [llms-full.txt](https://antigem.github.io/llms-full.txt).

## 2.0.8 · 2026-12-28

1. Custom v2.0.8 build (version_code 162): app update checks, launch dialogs, and background update notifications are permanently frozen.
2. OpenCode models inside Antigravity chats: pick any enabled OpenCode model directly from Antigravity's model picker to run full-access turns in the same project directory.
3. Bidirectional session continuity: switch freely between Antigravity models and OpenCode models in the same thread with automatic context handoff in both directions.
4. Bridge now keeps /api/opencode enabled whenever Antigravity is enabled so OpenCode models remain accessible.
