package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/StanislavSizhuk/crdtsim_go/server"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
)

// commit is set with -ldflags -X: .git is not in the docker build context.
var commit = "unknown"

const (
	exitOK      = 0
	exitRuntime = 1
	exitConfig  = 2
)

const healthURL = "http://127.0.0.1:8080/healthz"

const healthTimeout = 3 * time.Second

const usageText = `usage: crdtserver <command>

commands:
  serve        apply pending migrations, then serve HTTP until SIGTERM
  migrate      apply pending migrations and exit
  admin        create a user or set a password: crdtserver admin help
  rotate-epochs
               after a restore: apply pending migrations, give every page a
               new epoch and move the identities of users, pages and devices
  healthcheck  exit 0 if the local server answers /healthz with 200
  version      print the commit and the Go version of this build
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	code := run(ctx, os.Args[1:], os.LookupEnv, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, lookup lookupFunc, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return exitConfig
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usageText)
		return exitOK
	case "admin":
		return runAdmin(ctx, rest, lookup, stdin, stdout, stderr, openAdminStore)
	case "serve", "migrate", "rotate-epochs", "healthcheck", "version":
	default:
		fmt.Fprintf(stderr, "crdtserver: unknown command %q\n\n%s", cmd, usageText)
		return exitConfig
	}
	if len(rest) > 0 {
		fmt.Fprintf(stderr, "crdtserver %s: unexpected arguments %q\n", cmd, rest)
		return exitConfig
	}
	switch cmd {
	case "serve":
		return runServe(ctx, lookup, stdout, stderr)
	case "migrate":
		return runMigrate(ctx, lookup, stdout, stderr)
	case "rotate-epochs":
		return runRotateEpochs(ctx, lookup, stdout, stderr)
	case "healthcheck":
		return checkHealth(ctx, healthURL, stderr)
	default:
		fmt.Fprintf(stdout, "crdtserver commit=%s go=%s platform=%s/%s\n",
			commit, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return exitOK
	}
}

func newLogger(stdout io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(stdout, nil))
}

func configFailed(cmd string, err error, stderr io.Writer) int {
	fmt.Fprintf(stderr, "crdtserver %s: %v\n", cmd, err)
	return exitConfig
}

func openMigrated(ctx context.Context, c store.Config, log *slog.Logger) (*store.Store, error) {
	st, err := store.Open(ctx, c)
	if err != nil {
		return nil, err
	}
	applied, err := st.Migrate(ctx)
	if err != nil {
		st.Close()
		return nil, err
	}
	log.Info("migrations applied", "versions", applied, "database", c.Database, "host", c.Host)
	return st, nil
}

func runMigrate(ctx context.Context, lookup lookupFunc, stdout, stderr io.Writer) int {
	dbc, err := loadDBConfig(lookup)
	if err != nil {
		return configFailed("migrate", err, stderr)
	}
	log := newLogger(stdout)
	st, err := openMigrated(ctx, dbc, log)
	if err != nil {
		log.Error("migrate failed", "err", err)
		return exitRuntime
	}
	st.Close()
	return exitOK
}

// runRotateEpochs migrates first: a dump may be older than the binary, and a
// newer one must fail before anything changes.
func runRotateEpochs(ctx context.Context, lookup lookupFunc, stdout, stderr io.Writer) int {
	dbc, err := loadDBConfig(lookup)
	if err != nil {
		return configFailed("rotate-epochs", err, stderr)
	}
	log := newLogger(stdout)
	st, err := openMigrated(ctx, dbc, log)
	if err != nil {
		log.Error("rotate-epochs failed", "err", err)
		return exitRuntime
	}
	defer st.Close()
	n, err := st.RotateEpochs(ctx, server.NewEpoch)
	if err != nil {
		log.Error("rotate-epochs failed", "err", err)
		return exitRuntime
	}
	log.Info("epochs rotated", "pages", n, "identity_gap", store.IdentityGap)
	return exitOK
}

func runServe(ctx context.Context, lookup lookupFunc, stdout, stderr io.Writer) int {
	dbc, err := loadDBConfig(lookup)
	if err != nil {
		return configFailed("serve", err, stderr)
	}
	sc, err := loadServeConfig(lookup)
	if err != nil {
		return configFailed("serve", err, stderr)
	}
	sc.Commit = commit
	log := newLogger(stdout)
	st, err := openMigrated(ctx, dbc, log)
	if err != nil {
		log.Error("start failed", "err", err)
		return exitRuntime
	}
	defer st.Close()
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", sc.ListenAddr)
	if err != nil {
		log.Error("start failed", "err", err)
		return exitRuntime
	}
	log.Info("serving", "addr", ln.Addr().String(), "origin", sc.PublicOrigin, "commit", commit)
	if err := server.New(sc, st, log).Run(ctx, ln); err != nil {
		log.Error("serve failed", "err", err)
		return exitRuntime
	}
	log.Info("stopped")
	return exitOK
}

func checkHealth(ctx context.Context, url string, stderr io.Writer) int {
	ctx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()
	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver healthcheck: %v\n", err)
		return exitRuntime
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver healthcheck: %v\n", err)
		return exitRuntime
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(stderr, "crdtserver healthcheck: %s answered %s\n", url, resp.Status)
		return exitRuntime
	}
	return exitOK
}
