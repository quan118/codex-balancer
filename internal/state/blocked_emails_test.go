package state

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
)

func TestMigrateBlockedEmailsPreservesSettings(t *testing.T) {
	for _, version := range []int{8, 9, 10, 11} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.db")
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(fmt.Sprintf("PRAGMA application_id = %d; PRAGMA user_version = %d;", ApplicationID, version) + currentSchema); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("ALTER TABLE settings DROP COLUMN blocked_emails; UPDATE settings SET fast_mode = 'on'"); err != nil {
				t.Fatal(err)
			}
			if version == 8 {
				if _, err := db.Exec("DROP TABLE admin_sessions"); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			store, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if got, err := store.FastMode(); err != nil || got != "on" {
				t.Fatalf("fast mode = %q, %v", got, err)
			}
			if got, err := store.BlockedEmails(); err != nil || got != "[]" {
				t.Fatalf("blocked emails = %q, %v", got, err)
			}
		})
	}
}

// Builds of the blocked-emails branch used schema 10 before account credits landed.
func TestMigrateBlockedEmailsBranchSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetBlockedEmails(`["owner@example.com"]`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec("ALTER TABLE accounts DROP COLUMN allow_credits; ALTER TABLE accounts DROP COLUMN last_reset_attempt_ns; PRAGMA user_version = 10"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if got, err := store.BlockedEmails(); err != nil || got != `["owner@example.com"]` {
		t.Fatalf("blocked emails = %q, %v", got, err)
	}
	var columns, version int
	if err := store.db.QueryRow("SELECT count(*) FROM pragma_table_info('accounts') WHERE name IN ('allow_credits', 'last_reset_attempt_ns')").Scan(&columns); err != nil || columns != 2 {
		t.Fatalf("credit columns = %d, %v", columns, err)
	}
	if err := store.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != schemaVersion {
		t.Fatalf("version = %d, %v", version, err)
	}
}
