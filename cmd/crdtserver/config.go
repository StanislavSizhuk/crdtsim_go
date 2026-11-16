package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/StanislavSizhuk/crdtsim/server"
	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// lookupFunc reads one environment variable, as os.LookupEnv does. Tests pass
// a map instead of changing the process environment.
type lookupFunc func(name string) (string, bool)

// configError is an invalid or missing variable; it maps to exit code 2 and
// names the variable (tech.md §22.4).
type configError struct {
	name string
	msg  string
}

func (e *configError) Error() string { return e.name + ": " + e.msg }

// env reads variables with defaults. An unset variable takes its default; a
// set but empty one is an error, since compose passes an empty value when a
// substitution is missing.
type env struct {
	lookup lookupFunc
}

func (e env) str(name, def string) (string, error) {
	v, ok := e.lookup(name)
	if !ok {
		return def, nil
	}
	if v == "" {
		return "", &configError{name, "must not be empty"}
	}
	return v, nil
}

func (e env) int(name string, def, lo, hi int) (int, error) {
	v, ok := e.lookup(name)
	if !ok {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		return 0, &configError{name, fmt.Sprintf("must be an integer from %d to %d, got %q", lo, hi, v)}
	}
	return n, nil
}

// loadDBConfig reads the DB_* variables and the password file.
func loadDBConfig(lookup lookupFunc) (store.Config, error) {
	e := env{lookup}
	var c store.Config
	var err error
	if c.Host, err = e.str("DB_HOST", "db"); err != nil {
		return c, err
	}
	if c.Database, err = e.str("DB_NAME", "crdt"); err != nil {
		return c, err
	}
	if c.User, err = e.str("DB_USER", "crdt"); err != nil {
		return c, err
	}
	file, err := e.str("DB_PASSWORD_FILE", "/run/secrets/db_password")
	if err != nil {
		return c, err
	}
	if c.Password, err = readPassword(file); err != nil {
		return c, &configError{"DB_PASSWORD_FILE", err.Error()}
	}
	return c, nil
}

// readPassword strips trailing newlines, as the postgres image entrypoint does
// with POSTGRES_PASSWORD_FILE, so both sides see the same password. The
// error never contains the file content.
func readPassword(file string) (string, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("cannot read the password file: %w", err)
	}
	pw := strings.TrimRight(string(b), "\r\n")
	switch {
	case pw == "":
		return "", fmt.Errorf("the password file %s is empty", file)
	case strings.ContainsAny(pw, "\r\n"):
		return "", fmt.Errorf("the password file %s must hold one line", file)
	}
	return pw, nil
}

// loadServeConfig reads the serve variables of tech.md §22.4 other than the
// database ones.
func loadServeConfig(lookup lookupFunc) (server.Config, error) {
	e := env{lookup}
	var c server.Config
	var err error
	if c.ListenAddr, err = e.str("LISTEN_ADDR", ":8080"); err != nil {
		return c, err
	}
	if _, port, perr := net.SplitHostPort(c.ListenAddr); perr != nil || !validPort(port) {
		return c, &configError{"LISTEN_ADDR", fmt.Sprintf("must be [host]:port, got %q", c.ListenAddr)}
	}
	origin, ok := lookup("PUBLIC_ORIGIN")
	if !ok || origin == "" {
		return c, &configError{"PUBLIC_ORIGIN", "is required, for example https://lists.example.org"}
	}
	if c.PublicOrigin, err = parseOrigin(origin); err != nil {
		return c, &configError{"PUBLIC_ORIGIN", err.Error()}
	}
	if c.SessionDays, err = e.int("SESSION_DAYS", 30, 1, 3650); err != nil {
		return c, err
	}
	const maxInt = int(^uint(0) >> 1)
	if c.MaxPageBytes, err = e.int("MAX_PAGE_BYTES", 4194304, 1, maxInt); err != nil {
		return c, err
	}
	if c.LogKeepBytes, err = e.int("LOG_KEEP_BYTES", 1048576, 1, maxInt); err != nil {
		return c, err
	}
	if c.LogKeepDays, err = e.int("LOG_KEEP_DAYS", 30, 1, maxInt); err != nil {
		return c, err
	}
	return c, nil
}

func validPort(p string) bool {
	n, err := strconv.Atoi(p)
	return err == nil && n >= 0 && n <= 65535
}

// parseOrigin accepts https://host[:port] with an optional trailing slash and
// returns it in the form a browser sends in Origin: lowercase, no slash
// (tech.md §22.4, §22.7). Anything else, such as a path, is rejected, since
// it would never match an Origin header.
func parseOrigin(s string) (string, error) {
	bad := fmt.Errorf("must be https://host[:port], got %q", s)
	u, err := url.Parse(strings.TrimSuffix(s, "/"))
	if err != nil || u.Hostname() == "" {
		return "", bad
	}
	origin := "https://" + strings.ToLower(u.Host)
	if !strings.EqualFold(strings.TrimSuffix(s, "/"), origin) {
		return "", bad
	}
	if strings.HasSuffix(u.Host, ":") {
		return "", bad
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return "", bad
		}
	}
	return origin, nil
}
