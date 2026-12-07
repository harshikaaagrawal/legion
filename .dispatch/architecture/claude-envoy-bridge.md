---
title: Claude Code plugin
parent: legion
depends_on: [envoy-client, contracts, pi-shared]
paths: [packages/claude-envoy]
---
The Claude Code plugin that delivers Envoy and Dispatch traffic into Claude Code sessions and carries the session's own conversation to Dispatch's live view. Its `dist/` bundles the envoy-client `dispatch` command, so a change there, such as `dispatch search` printing each ask hit's answer state, reaches Claude Code only with `dist/` rebuilt. It takes the session's messages from the listener's relay of the session's own durable consumer, asked for at every registration and acknowledged once the plugin has put the message into the session's conversation: the row the plugin's mod added in a terminal session, or the user message Claude Code re-emitted in a Legion pane (`packages/envoy/docs/architecture.md`, "Session consumers"); every Envoy message reaches it on that relay subject, and the one other subscription it holds, the live view's control subject (`agentstream.<session_id>.control`), carries a viewer's replay request and watch pings rather than Envoy traffic; a registration the listener can give no consumer is refused by name, which leaves the session with Envoy inbound unavailable until a later heartbeat gets one. It reaches the session through a Claude Code mod of its own (`hooks/mod.ts`) over a Unix socket, which is also where the live view's frames and a person's model and thinking picks go, and it advertises the delivery modes that link can carry. It dials NATS with the client's shared connection options (a ping every 10 s, so a frozen path is left within 30 s), and registers as `plugin` `@sjawhar/claude-envoy` with the install's commit (the version directory Claude Code's plugin cache holds it under) as `plugin_version`, or `source` outside the plugin cache. Its session hooks add context at every session start, resume, compaction and subagent start: the session's open asks, the `dispatch-first` skill, and what people wrote to the session in the last 72 hours, read from Dispatch's `GET /api/v1/agents/{session_id}/answers` through `@legion/envoy-client/session-answers` within 800 ms of the hook's start, a subagent reading its parent's. A test runs the Claude Code release `.claude-code-pin` pins against a stand-in model and Dispatch.

The channel records each handled Send or Aside attempt before asking Dispatch to accept it, one request at a time in relay order.
It does not wait for earlier Claude Code writes before asking.
An ordered queue hands the accepted turns and cards to Claude Code.
For a frame that writes to the conversation, the channel waits for confirmation and records the delivery before answering `done`.
Typed commands and live BTW do not wait for a conversation write.
Shutdown and `/clear` prevent the old relay from starting another accept or host handoff, even if the process resumes the same session id.
Shutdown starts registry removal without waiting for Dispatch accepts or replies.
The channel gives closed relay replies the same settling budget as pending registry writes, in parallel, before draining NATS.
If the relay closes before handoff, the channel replies to each confirmed plain Send or Aside as the original recipient.
The reply says the agent did not see the message and can receive it if the original session resumes.
The listener keeps the frame so it can return as a card.
When Dispatch confirms a slash command, the channel records it as queued before it prepares the next frame.
The channel checks that the relay is open, records the start, and hands off the command without yielding between those steps.
The receipt holds the attempt key and status in the original session's state file, not the command text.
If the relay closes before handoff or the listener returns a queued command after a restart, the original session replies that the command was not sent.
The channel settles the frame after Dispatch confirms the reply.
A started command or an answered refusal settles without a new reply.
The channel never runs or shows a receipt-bearing frame as a card on replay.
A refusal does not delay later host writes.
The channel refuses a queued BTW as the original recipient and settles its frame after Dispatch records the refusal.
It does not start a side turn.

The channel-server process mints one client instance id when it starts and sends it on every registration, on every claim and release, and on each deregistration, so a `/clear` handoff removes the old session's registry entry only while that entry is still this process's. Its role claims are soft and name the session they continue, and the listener grants one only when that predecessor has no live entry, when its live entry carries this process's instance id, or when either side carries no instance id. A claim of a role already held under this session's own id is decided on the standing claim: granted to the process that claim names, granted once nobody renewed it inside the live window, and otherwise refused. The role record on disk names the process that wrote it, so a record another process wrote is pressed only while this process holds no role, and the heartbeat's re-assertion confirms the role only when the lookup names this session and this process and the claim carries no hand-back mark. Those two readings are the client contract's own rather than this bridge's: `mayActOnRoleRecord` and `roleHeldBy` in `@legion/envoy-client/transport`, which `packages/pi-envoy` calls too and which read an empty instance id as none, since the lookup leaves `client_instance_id` out where the claim names no process. A lookup that answers `handed_back` is a role this process does not hold, so a hold an older client's hand-back marked is claimed again on the next heartbeat and the grant, a fresh record, clears the mark. A refusal that names the predecessor itself keeps that session's role record, because the record belongs to the live holder, and a refusal naming this session under another process keeps the role, refreshes the record and asks again on the next heartbeat. A refusal naming any other session ends the role and removes the record. This process hands no role lane back — it releases a role only by deregistering the whole session — so the release the listener may have to fail against its own holder's renewal is not a path it takes, and the hand-back mark an older client's release leaves is not one it writes either; the registration that renews its claims is what keeps them, whatever topics that registration carries, and only a claim the listener has marked handed back goes unrenewed.

Its bundles inline `@legion/cipher-client` with the rest of the workspace, so the bundled `dispatch` command, `envoy-send` and the channel server all take a Dispatch or listener credential from the secrets broker when no bearer is configured; `scripts/build-inputs.txt` lists that package, since a change there changes this build.

Its Dispatch requests name it in their `User-Agent`. They still call `/api/v1`, which Dispatch deprecates from the first `legion-envoy` release that carries pull request #4274, the release that first serves `/api/v2`.

The `interrupt` compatibility case in `tests/agent-stream-control.test.ts` drives the existing control handler.
It verifies that the handler sends no answer to Stop and still answers a later replay with the conversation.
The live Stop rig in `scripts/e2e/dispatch-live-stop.sh` checks the other older clients.
