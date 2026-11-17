// Command crdtserver runs the shared lists server (tech.md §22): the HTTP
// API and the hub protocol in front of PostgreSQL.
//
// Usage:
//
//	crdtserver <command>
//
// Commands:
//
//	serve        apply pending migrations, then serve HTTP until SIGTERM
//	migrate      apply pending migrations and exit
//	admin create -login <l> [-admin]
//	             create a user with the password from the first line of stdin
//	admin password -login <l>
//	             set a user's password from stdin and drop their sessions
//	rotate-epochs
//	             after a restore: apply pending migrations, give every page a
//	             new epoch and move the identities of users, pages and devices
//	healthcheck  exit 0 if GET http://127.0.0.1:8080/healthz answers 200
//	version      print the commit and the Go version of this build
//
// The configuration comes from the environment (§22.4): LISTEN_ADDR,
// PUBLIC_ORIGIN, DB_HOST, DB_NAME, DB_USER, DB_PASSWORD_FILE, SESSION_DAYS,
// MAX_PAGE_BYTES, LOG_KEEP_BYTES, LOG_KEEP_DAYS; admin reads only the DB_*
// ones and does not migrate; rotate-epochs reads only the DB_* ones. Logs of
// serve, migrate and rotate-epochs are JSON on stdout.
//
// Exit codes: 0 success, 1 runtime error, 2 usage or configuration error.
package main
