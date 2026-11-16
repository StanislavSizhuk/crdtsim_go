// Package server is the HTTP side of the shared lists server (tech.md §22):
// the API, sessions, access checks and the WebSocket endpoint of the hub
// protocol. It is not a core package (§14): it runs goroutines and reads the
// clock, with the concurrency model of §22.2.
package server
