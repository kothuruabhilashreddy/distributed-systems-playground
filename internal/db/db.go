// /internal/db/db.go

package db

import (
	"database/sql"
	"fmt"
	"strconv"

	tpp "github.com/F24-CSE535/2pc-kothuruabhilashreddy/internal/proto"
	_ "github.com/mattn/go-sqlite3" // SQLite driver
)

func InitDB(serverID string, cluster string) (*sql.DB, error) {
	dbName := serverID + ".db"
	db, err := sql.Open("sqlite3", dbName)
	if err != nil {
		return nil, fmt.Errorf("failed to open database for server %s: %v", serverID, err)
	}

	// Create the DataStore table
	datastoreQuery := `
	CREATE TABLE IF NOT EXISTS DataStore (
		ID INTEGER PRIMARY KEY AUTOINCREMENT,
		AcceptNumBN TEXT,
		AcceptNumServer TEXT,
		TransactionStatus TEXT,
		Sender INTEGER,
		Receiver INTEGER,
		Amount INTEGER
	);`
	if _, err := db.Exec(datastoreQuery); err != nil {
		return nil, fmt.Errorf("failed to create DataStore table for server %s: %v", serverID, err)
	}

	// Create the Locks table
	locksQuery := `
	CREATE TABLE IF NOT EXISTS Locks (
		DataItem INTEGER PRIMARY KEY,
		IsLocked BOOLEAN
	);`
	if _, err := db.Exec(locksQuery); err != nil {
		return nil, fmt.Errorf("failed to create Locks table for server %s: %v", serverID, err)
	}

	// Create the WAHL table
	wahlQuery := `
	CREATE TABLE IF NOT EXISTS WAHL (
		ID INTEGER PRIMARY KEY AUTOINCREMENT,
		BallotNumber INTEGER,
		AcceptServer String,
		Sender INTEGER,
		Receiver INTEGER,
		Amount INTEGER,
		Status TEXT
	);`
	if _, err := db.Exec(wahlQuery); err != nil {
		return nil, fmt.Errorf("failed to create WAHL table for server %s: %v", serverID, err)
	}

	// Create the Balances table
	balanceQuery := `
	CREATE TABLE IF NOT EXISTS Balances (
		ID INTEGER PRIMARY KEY AUTOINCREMENT,
		DataItem INTEGER,
		Amount INTEGER
	);`
	if _, err := db.Exec(balanceQuery); err != nil {
		return nil, fmt.Errorf("failed to create Balances table for server %s: %v", serverID, err)
	}

	// Determine the range of data items based on the cluster
	clusterNum, err := strconv.Atoi(cluster[1:]) // Assuming cluster is in the form "C1", "C2", etc.
	if err != nil {
		return nil, fmt.Errorf("invalid cluster format: %v", err)
	}
	start := (clusterNum-1)*1000 + 1
	end := clusterNum * 1000

	// Insert initial data into Locks and Balances tables
	tx, err := db.Begin()
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction for server %s: %v", serverID, err)
	}

	locksStmt, err := tx.Prepare("INSERT INTO Locks (DataItem, IsLocked) VALUES (?, ?)")
	if err != nil {
		return nil, fmt.Errorf("failed to prepare Locks statement: %v", err)
	}
	defer locksStmt.Close()

	balancesStmt, err := tx.Prepare("INSERT INTO Balances (DataItem, Amount) VALUES (?, ?)")
	if err != nil {
		return nil, fmt.Errorf("failed to prepare Balances statement: %v", err)
	}
	defer balancesStmt.Close()

	for i := start; i <= end; i++ {
		if _, err := locksStmt.Exec(i, false); err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("failed to insert into Locks table: %v", err)
		}
		if _, err := balancesStmt.Exec(i, 10); err != nil {
			tx.Rollback()
			return nil, fmt.Errorf("failed to insert into Balances table: %v", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %v", err)
	}

	return db, nil
}

func IsLocked(dbName string, sender, receiver int64) (bool, error) {
	// Connect to the database
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return false, fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	// Query to check locks
	query := `
		SELECT COUNT(*) 
		FROM locks 
		WHERE (DataItem = ? OR DataItem = ?) AND isLocked = TRUE
	`

	var lockCount int
	err = db.QueryRow(query, sender, receiver).Scan(&lockCount)
	if err != nil {
		return false, fmt.Errorf("error executing query: %v", err)
	}

	// Return true if locks exist
	return lockCount > 0, nil
}

// CheckSufficientBalance checks if the sender has enough balance for the transaction.
func CheckSenderBalance(dbName string, sender int64, amount int64) (bool, error) {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return false, fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	query := `
		SELECT amount 
		FROM balances 
		WHERE dataitem = ?
	`

	var balance int64
	err = db.QueryRow(query, sender).Scan(&balance)
	if err != nil {
		if err == sql.ErrNoRows {
			return true, nil
		}
		return false, fmt.Errorf("error executing query: %v", err)
	}

	return balance >= amount, nil
}

// LockDataItems locks the sender and receiver in the locks table.
func LockDataItems(dbName string, sender, receiver int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	query := `
		UPDATE locks 
		SET isLocked = TRUE 
		WHERE DataItem = ? OR DataItem = ?
	`

	result, err := db.Exec(query, sender, receiver)
	if err != nil {
		return fmt.Errorf("error executing query: %v", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %v", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("no rows were locked; ensure sender and receiver exist")
	}

	return nil
}

func CommitIntraShard(dbName string, acceptNumBN int64, acceptNumServer string, sender, receiver, amount int64) error {
	// Update balances
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	updateBalanceQuery := `UPDATE Balances SET Amount = Amount + ? WHERE DataItem = ?`
	_, err = db.Exec(updateBalanceQuery, -amount, sender)
	if err != nil {
		return fmt.Errorf("failed to update sender balance: %v", err)
	}
	_, err = db.Exec(updateBalanceQuery, amount, receiver)
	if err != nil {
		return fmt.Errorf("failed to update receiver balance: %v", err)
	}

	// Release locks
	releaseLocksQuery := `UPDATE Locks SET IsLocked = False WHERE DataItem = ? OR DataItem = ?`
	_, err = db.Exec(releaseLocksQuery, sender, receiver)
	if err != nil {
		return fmt.Errorf("failed to release locks: %v", err)
	}

	// Add a record to the DataStore table
	insertDataStoreQuery := `INSERT INTO DataStore (AcceptNumBN, AcceptNumServer, TransactionStatus, Sender, Receiver, Amount) VALUES (?, ?, ?, ?, ?, ?)`
	_, err = db.Exec(insertDataStoreQuery, acceptNumBN, acceptNumServer, "", sender, receiver, amount)
	if err != nil {
		return fmt.Errorf("failed to insert into DataStore: %v", err)
	}

	return nil
}

func CatchUpBalance(dbName string, sender, receiver, amount int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	updateBalanceQuery := `UPDATE Balances SET Amount = Amount + ? WHERE DataItem = ?`
	_, err = db.Exec(updateBalanceQuery, -amount, sender)
	if err != nil {
		return fmt.Errorf("failed to update sender balance: %v", err)
	}
	_, err = db.Exec(updateBalanceQuery, amount, receiver)
	if err != nil {
		return fmt.Errorf("failed to update receiver balance: %v", err)
	}
	return nil
}

func RemoveFromWAHL(dbName string, acceptNumBN int64, acceptNumServer string) error {
	fmt.Println("removing record from wahl....")
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	query := `DELETE FROM WAHL WHERE BallotNumber = ? and AcceptServer = ?`
	_, err = db.Exec(query, acceptNumBN, acceptNumServer)
	if err != nil {
		return fmt.Errorf("failed to delete from WAHL: %v", err)
	}
	return nil
}

func AddToWAHL(dbName string, acceptNumBN int64, acceptNumServer string, sender, receiver, amount int64, status string) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	query := `INSERT INTO WAHL (BallotNumber, AcceptServer, Sender, Receiver, Amount, Status) VALUES (?, ?, ?, ?, ?, ?)`
	_, err = db.Exec(query, acceptNumBN, acceptNumServer, sender, receiver, amount, status)
	if err != nil {
		fmt.Println("error adding to wahl", acceptNumBN, acceptNumServer, sender, receiver, err)
		return fmt.Errorf("failed to insert into WAHL: %v", err)
	}
	return nil
}

func AddToDataStore(dbName string, acceptNumBN int64, acceptNumServer, transactionStatus string, sender, receiver, amount int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	insertDataStoreQuery := `INSERT INTO DataStore (AcceptNumBN, AcceptNumServer, TransactionStatus, Sender, Receiver, Amount) VALUES (?, ?, ?, ?, ?, ?)`
	_, err = db.Exec(insertDataStoreQuery, acceptNumBN, acceptNumServer, transactionStatus, sender, receiver, amount)
	if err != nil {
		return fmt.Errorf("failed to insert into DataStore: %v", err)
	}
	fmt.Println("record added to data store")
	return nil
}

func ReleaseLocks(dbName string, sender, receiver int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	releaseLocksQuery := `UPDATE Locks SET IsLocked = False WHERE DataItem = ? OR DataItem = ?`
	_, err = db.Exec(releaseLocksQuery, sender, receiver)
	if err != nil {
		return fmt.Errorf("failed to release locks: %v", err)
	}
	return nil
}

func SetLocks(dbName string, sender, receiver int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	releaseLocksQuery := `UPDATE Locks SET IsLocked = True WHERE DataItem = ? OR DataItem = ?`
	_, err = db.Exec(releaseLocksQuery, sender, receiver)
	if err != nil {
		return fmt.Errorf("failed to release locks: %v", err)
	}
	return nil
}

func UpdateBalance(dbName string, sender, receiver, amount int64) error {
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()
	updateBalanceQuery := `UPDATE Balances SET Amount = Amount + ? WHERE DataItem = ?`
	_, err = db.Exec(updateBalanceQuery, -amount, sender)
	if err != nil {
		return fmt.Errorf("failed to update sender balance: %v", err)
	}
	_, err = db.Exec(updateBalanceQuery, amount, receiver)
	if err != nil {
		return fmt.Errorf("failed to update receiver balance: %v", err)
	}
	return nil
}

func PrintBalance(dbName string, dataItem int64) (int64, error) {
	// Connect to the database
	fmt.Println("Connecting to ", dbName, ".db")
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return -1, fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	// Query to check locks
	query := `
		SELECT Amount
		FROM Balances 
		WHERE DataItem = ?
	`

	var amount int64
	err = db.QueryRow(query, dataItem).Scan(&amount)
	if err != nil {
		return -1, fmt.Errorf("error executing query: %v", err)
	}

	// Return true if locks exist
	return amount, nil
}

func FetchDataStore(dbName string) (*tpp.DataStoreRecords, error) {
	fmt.Println("Connecting to ", dbName, ".db")
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	// Query to fetch records
	query := `SELECT AcceptNumBN, AcceptNumServer, TransactionStatus, Sender, Receiver, Amount FROM DataStore`
	rows, err := db.Query(query)
	if err != nil {
		return nil, fmt.Errorf("error executing query: %v", err)
	}
	defer rows.Close()

	var records []*tpp.DataStore
	for rows.Next() {
		record := &tpp.DataStore{}
		err := rows.Scan(&record.AcceptNumBN, &record.AcceptNumServer, &record.TransactionStatus, &record.Sender, &record.Receiver, &record.Amount)
		if err != nil {
			return nil, fmt.Errorf("error scanning row: %v", err)
		}
		records = append(records, record)
	}

	// Check for errors encountered during iteration
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %v", err)
	}

	// Return empty records if no rows are found
	return &tpp.DataStoreRecords{
		Record: records,
	}, nil
}

func CatchUpDataStore(dbName string, startItem, endItem int64) ([]*tpp.DataStore, error) {
	// Open the database connection
	db, err := sql.Open("sqlite3", fmt.Sprintf("%s.db", dbName))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %v", err)
	}
	defer db.Close()

	releaseLocksQuery := `SELECT AcceptNumBN, AcceptNumServer, TransactionStatus, Sender, Receiver, Amount
                           FROM DataStore
						   WHERE AcceptNumBN >= ? AND AcceptNumBN <= ?`

	// WHERE AcceptNumBN >= ? AND AcceptNumBN <= ?

	rows, err := db.Query(releaseLocksQuery, startItem, endItem)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %v", err)
	}
	defer rows.Close()

	var records []*tpp.DataStore

	for rows.Next() {
		var record tpp.DataStore
		if err := rows.Scan(&record.AcceptNumBN, &record.AcceptNumServer, &record.TransactionStatus, &record.Sender, &record.Receiver, &record.Amount); err != nil {
			return nil, fmt.Errorf("failed to scan row: %v", err)
		}
		records = append(records, &record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %v", err)
	}

	return records, nil
}
