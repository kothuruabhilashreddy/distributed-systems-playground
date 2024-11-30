// /internal/db/db.go

package db

import (
	"database/sql"
	"fmt"

	_ "github.com/mattn/go-sqlite3" // SQLite driver
)

// initDB creates and initializes the SQLite database for each server
func InitDB(serverID string) (*sql.DB, error) {
	dbName := serverID + ".db"
	db, err := sql.Open("sqlite3", dbName)
	if err != nil {
		return nil, fmt.Errorf("failed to open database for server %s: %v", serverID, err)
	}

	// Create the PaxosLog table for the server if not already present
	query := `
	CREATE TABLE IF NOT EXISTS PaxosLog (
		ID INTEGER PRIMARY KEY AUTOINCREMENT,
		Sender TEXT,
		Receiver TEXT,
		Amount INTEGER,
		Timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
	);`
	_, err = db.Exec(query)
	if err != nil {
		return nil, fmt.Errorf("failed to create table for server %s: %v", serverID, err)
	}

	return db, nil
}
