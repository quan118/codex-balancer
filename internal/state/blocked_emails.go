package state

import (
	"context"
	"database/sql"
	"fmt"
)

const blockedEmailsSchema = `ALTER TABLE settings ADD COLUMN blocked_emails TEXT NOT NULL DEFAULT '[]';`

func (s *Store) migrateBlockedEmails() error {
	return s.immediate(func(conn *sql.Conn) error {
		ctx := context.Background()
		var present int
		if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM pragma_table_info('settings') WHERE name = 'blocked_emails'").Scan(&present); err != nil {
			return err
		}
		if present == 0 {
			if _, err := conn.ExecContext(ctx, blockedEmailsSchema); err != nil {
				return fmt.Errorf("migrate blocked emails: %w", err)
			}
		}
		_, err := conn.ExecContext(ctx, "PRAGMA user_version = 12")
		return err
	})
}

func (s *Store) BlockedEmails() (string, error) {
	var value string
	err := s.db.QueryRow("SELECT blocked_emails FROM settings WHERE id = 1").Scan(&value)
	return value, err
}

func (s *Store) SetBlockedEmails(value string) error {
	_, err := s.db.Exec("UPDATE settings SET blocked_emails = ? WHERE id = 1", value)
	return err
}
