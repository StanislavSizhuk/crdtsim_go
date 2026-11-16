package store

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestEmbeddedMigrations checks the naming rule of tech.md §22.6 on the files
// built into the binary, so a bad file fails here and not on a deploy.
func TestEmbeddedMigrations(t *testing.T) {
	ms, err := embeddedMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) == 0 || ms[0].name != "0001_init.sql" {
		t.Fatalf("first migration = %+v, want 0001_init.sql", ms)
	}
	for i, m := range ms {
		if m.version != i+1 {
			t.Errorf("migration %s has version %d, want %d", m.name, m.version, i+1)
		}
		if strings.TrimSpace(m.sql) == "" {
			t.Errorf("migration %s is empty", m.name)
		}
	}
}

func TestLoadMigrations(t *testing.T) {
	sql := &fstest.MapFile{Data: []byte("select 1;")}
	tests := []struct {
		name    string
		fsys    fstest.MapFS
		want    []int
		wantErr string
	}{
		{"ordered", fstest.MapFS{"0002_b.sql": sql, "0001_a.sql": sql, "0003_c_d.sql": sql}, []int{1, 2, 3}, ""},
		{"empty", fstest.MapFS{}, nil, "none found"},
		{"gap", fstest.MapFS{"0001_a.sql": sql, "0003_c.sql": sql}, nil, "version 3, want 2"},
		{"starts at zero", fstest.MapFS{"0000_a.sql": sql}, nil, "version 0, want 1"},
		{"duplicate version", fstest.MapFS{"0001_a.sql": sql, "0001_b.sql": sql}, nil, "version 1, want 2"},
		{"short number", fstest.MapFS{"1_a.sql": sql}, nil, "must match"},
		{"upper case", fstest.MapFS{"0001_Init.sql": sql}, nil, "must match"},
		{"no name", fstest.MapFS{"0001.sql": sql}, nil, "must match"},
		{"other extension", fstest.MapFS{"0001_a.sql": sql, "0002_b.txt": sql}, nil, "must match"},
		{"directory", fstest.MapFS{"0001_a.sql/x": sql}, nil, "must match"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms, err := loadMigrations(tt.fsys)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got []int
			for _, m := range ms {
				got = append(got, m.version)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("versions = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("versions = %v, want %v", got, tt.want)
				}
			}
		})
	}
}

// TestConnString checks that every field reaches pgx unchanged, including a
// base64 password with the characters a URL must escape.
func TestConnString(t *testing.T) {
	c := Config{Host: "db", Database: "crdt", User: "crdt", Password: "a+b/c=d@e:f%g?h#i j"}
	cfg, err := pgxpool.ParseConfig(c.connString())
	if err != nil {
		t.Fatal(err)
	}
	cc := cfg.ConnConfig
	if cc.Host != "db" || cc.Port != port || cc.Database != "crdt" || cc.User != "crdt" || cc.Password != c.Password {
		t.Fatalf("parsed host=%q port=%d database=%q user=%q password=%q", cc.Host, cc.Port, cc.Database, cc.User, cc.Password)
	}
	if cc.TLSConfig != nil || len(cc.Fallbacks) != 0 {
		t.Fatalf("TLS config %v, fallbacks %d: want plain TCP only (the backend network is internal)", cc.TLSConfig, len(cc.Fallbacks))
	}
	if cc.ConnectTimeout.Seconds() != connectTimeoutSec {
		t.Fatalf("connect timeout %v, want %ds", cc.ConnectTimeout, connectTimeoutSec)
	}
}
