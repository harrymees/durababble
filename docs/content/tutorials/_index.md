---
title: "Tutorials"
linkTitle: "Tutorials"
weight: 90
collapsible: false
---

# Tutorials

Step-by-step walkthroughs that build something concrete with Durababble's primitives. Where the [Workflows](../workflows.md) and [Durable Objects](../durable-objects.md) docs explain each feature on its own, tutorials show how those features fit together in an end-to-end project you can actually run.

Each tutorial assumes you have followed [Installation](../install.md) and have a database the store can connect to. After that, every step is a small piece of code you can paste into a file and run.

Tutorials currently available:

- [Build A Durable Agent Loop](agent-loop.md) — write an LLM tool-calling agent whose conversation, tool calls, and file-system state all survive process restarts.
- [Build A Durable Chat Room](chat-room.md) — build a multi-user room whose message log is durable and whose scheduled announcements resume after worker restarts.
- [Build A Live Bidirectional Channel](bidi-channels.md) — route a browser WebSocket straight onto a durable object's `expose_bidi` channel, so the frontend speaks a custom realtime protocol directly with the object that owns its state.
