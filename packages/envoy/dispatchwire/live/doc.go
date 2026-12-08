// Package live holds the Go declarations of the frames that an open page and Dispatch send each
// other over Dispatch's GET /ws/live socket: the frames a page sends to subscribe to a view,
// resume it and unsubscribe, and the snapshots, deltas, event frames, endings, errors and
// heartbeats that Dispatch answers. They mirror packages/contracts/src/dispatch-api.ts's Live* and
// DeliveryLive* frames. The package imports only the standard library, so any Go client of the
// socket can import it without the server; the server package internal/dispatch/api keeps the
// socket's behaviour.
package live
