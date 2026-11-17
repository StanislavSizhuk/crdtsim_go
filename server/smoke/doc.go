// Package smoke holds the phases of make deploy-smoke (tech.md §22.11,
// §22.12 v31): T30 and T26 end to end against a live stack of PostgreSQL,
// crdtserver and Caddy.
//
// The tests carry the build tag smoke, and every go test run is one phase.
// Between the phases the Makefile restarts the server, takes a backup and
// restores it, so the restore is the real deploy-restore. The phases run in
// the network namespace of the stack's Caddy and see the stack only through
// HTTPS and WebSocket, as a browser does. They hand their state on in a
// JSON file of the smoke directory, as a browser keeps its clients in
// IndexedDB. Only this file builds without the tag.
package smoke
