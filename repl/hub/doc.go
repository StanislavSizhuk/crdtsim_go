// Package hub implements the hub protocol of the shared lists server
// (tech.md §22.9): the delta-state protocol of §6.3 for a star with one
// persistent relay. Page is the server side of one page, Client the browser
// side; both are single-threaded and deal in messages, not connections.
//
// It is a core package (§14): stdlib and crdt only, no goroutines, clock or
// I/O, and it builds for GOOS=js GOARCH=wasm, since the browser client runs
// it. Every input from the network is decoded strictly and can make Page or
// Client return an error, never panic.
package hub
