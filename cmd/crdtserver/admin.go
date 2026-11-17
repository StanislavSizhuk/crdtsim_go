package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/StanislavSizhuk/crdtsim/server"
	"github.com/StanislavSizhuk/crdtsim/server/store"
)

const adminUsage = `usage: crdtserver admin <command> -login <login> < password

commands:
  create [-admin]  create a user; exit 1 if the login exists
  password         set a new password and drop the user's sessions;
                   exit 1 if the login does not exist

The password is the first line of stdin. Only the DB_* variables are read,
and no migration runs: the commands work on the database serve migrated.
`

// maxPasswordLine bounds the read of stdin; the longest valid password has
// 128 bytes (tech.md §22.7), so a longer line fails the rule anyway.
const maxPasswordLine = 4096

// adminStore is the part of the store the admin commands use, so tests run
// them without PostgreSQL.
type adminStore interface {
	CreateUser(ctx context.Context, login, hash string, admin bool) (int64, error)
	UserByLogin(ctx context.Context, login string) (store.User, error)
	UpdateUser(ctx context.Context, id int64, p store.UserPatch, keep []byte) error
	Close()
}

// adminOpener connects to the database of c.
type adminOpener func(ctx context.Context, c store.Config) (adminStore, error)

// openAdminStore opens the real store. It returns a nil interface, not a
// nil *store.Store, on failure.
func openAdminStore(ctx context.Context, c store.Config) (adminStore, error) {
	st, err := store.Open(ctx, c)
	if err != nil {
		return nil, err
	}
	return st, nil
}

// readPasswordLine returns the first line of r without its "\n" or "\r\n"
// (tech.md §22.5). Nothing else is trimmed: spaces are part of a password.
func readPasswordLine(r io.Reader) (string, error) {
	line, err := bufio.NewReader(io.LimitReader(r, maxPasswordLine)).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", fmt.Errorf("cannot read stdin: %w", err)
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if line == "" {
		return "", errors.New("stdin holds no password")
	}
	return line, nil
}

// runAdmin runs admin create and admin password (tech.md §22.5): exit 2 for
// any invalid input, checked before the database is opened, and 1 for a
// database error, an existing login (create) or an unknown one (password).
// No message contains the password.
func runAdmin(ctx context.Context, args []string, lookup lookupFunc, stdin io.Reader, stdout, stderr io.Writer, open adminOpener) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, adminUsage)
		return exitConfig
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, adminUsage)
		return exitOK
	case "create", "password":
	default:
		fmt.Fprintf(stderr, "crdtserver admin: unknown command %q\n\n%s", sub, adminUsage)
		return exitConfig
	}
	name := "admin " + sub
	fs := flag.NewFlagSet("crdtserver "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	loginFlag := fs.String("login", "", "login of the user")
	adminFlag := new(bool)
	if sub == "create" {
		fs.BoolVar(adminFlag, "admin", false, "make the user an admin")
	}
	if err := fs.Parse(rest); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitConfig
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "crdtserver %s: unexpected arguments %q\n", name, fs.Args())
		return exitConfig
	}
	login, err := server.NormalizeLogin(*loginFlag)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver %s: -login: %v\n", name, err)
		return exitConfig
	}
	dbc, err := loadDBConfig(lookup)
	if err != nil {
		return configFailed(name, err, stderr)
	}
	pw, err := readPasswordLine(stdin)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver %s: %v\n", name, err)
		return exitConfig
	}
	hash, err := server.HashPassword(pw)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver %s: the password on stdin: %v\n", name, err)
		return exitConfig
	}

	st, err := open(ctx, dbc)
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver %s: %v\n", name, err)
		return exitRuntime
	}
	defer st.Close()
	if sub == "create" {
		id, err := st.CreateUser(ctx, login, hash, *adminFlag)
		if errors.Is(err, store.ErrLoginTaken) {
			fmt.Fprintf(stderr, "crdtserver %s: the login %s exists\n", name, login)
			return exitRuntime
		}
		if err != nil {
			fmt.Fprintf(stderr, "crdtserver %s: %v\n", name, err)
			return exitRuntime
		}
		fmt.Fprintf(stdout, "created user %s, id %d, admin %t\n", login, id, *adminFlag)
		return exitOK
	}
	u, err := st.UserByLogin(ctx, login)
	if err == nil {
		err = st.UpdateUser(ctx, u.ID, store.UserPatch{PasswordHash: &hash}, nil)
	}
	if errors.Is(err, store.ErrNotFound) {
		fmt.Fprintf(stderr, "crdtserver %s: no user has the login %s\n", name, login)
		return exitRuntime
	}
	if err != nil {
		fmt.Fprintf(stderr, "crdtserver %s: %v\n", name, err)
		return exitRuntime
	}
	fmt.Fprintf(stdout, "set the password of %s and dropped their sessions\n", login)
	return exitOK
}
