/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
 */

package mysql

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
)

// Concurrent transactions are interleaved explicitly: each history below opens two transactions, interleaves their
// statements, and commits them in a fixed order. Each test pins down one property in both directions: histories
// that must be allowed commit, and histories that must not be allowed abort.

func setupTwo(t *testing.T, schema ...string) (*session, *session) {
	s := newTestServer(t)
	a := s.session()
	a.exec("CREATE DATABASE db")
	a.exec("USE db")
	for _, q := range schema {
		a.exec(q)
	}
	b := s.session()
	b.exec("USE db")
	return a, b
}

func (c *session) commitErr() error {
	_, err := c.query("COMMIT")
	return err
}

func isDeadlock(err error) bool { return sql.ErrLockDeadlock.Is(err) }

// Inserting different keys into one table touches the same table definition and the same primary-index leaf. Both
// transactions must commit: neither read anything the other wrote.
func TestConcurrentInsertsOfDifferentKeysCommit(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 1)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO t VALUES (2, 2)")
	b.exec("INSERT INTO t VALUES (3, 3)")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("second: %v", err)
	}
	a.expect("SELECT id FROM t", "[1]", "[2]", "[3]")
}

// Inserting the same key twice must not succeed twice: the second committer aborts with a retryable error.
func TestConcurrentInsertsOfTheSameKeyConflict(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO t VALUES (7, 1)")
	b.exec("INSERT INTO t VALUES (7, 2)")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); !isDeadlock(err) {
		t.Fatalf("second: want a deadlock error, got %v", err)
	}
	a.expect("SELECT * FROM t", "[7 1]")
}

// A commit that fails with a deadlock error ends the transaction, as it does in MySQL: the connection's next
// statement runs in a new transaction and, outside BEGIN, commits on its own. A client that retries the statement
// must not meet "the transaction has already ended", or have its write left pending in a transaction nobody commits.
func TestConnectionIsUsableAfterFailedCommit(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO t VALUES (7, 1)")
	b.exec("INSERT INTO t VALUES (7, 2)")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); !isDeadlock(err) {
		t.Fatalf("second: want a deadlock error, got %v", err)
	}
	b.exec("INSERT INTO t VALUES (8, 3)")
	a.expect("SELECT * FROM t", "[7 1]", "[8 3]")
}

// Updating different rows of one table commits; updating the same row twice does not (no lost update).
func TestConcurrentUpdates(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 0), (2, 0)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("UPDATE t SET v = v + 1 WHERE id = 1")
	b.exec("UPDATE t SET v = v + 1 WHERE id = 2")
	if err := a.commitErr(); err != nil {
		t.Fatalf("different rows, first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("different rows, second: %v", err)
	}

	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("UPDATE t SET v = v + 1 WHERE id = 1")
	b.exec("UPDATE t SET v = v + 1 WHERE id = 1")
	if err := a.commitErr(); err != nil {
		t.Fatalf("same row, first: %v", err)
	}
	if err := b.commitErr(); !isDeadlock(err) {
		t.Fatalf("same row, second: want a deadlock error, got %v", err)
	}
	a.expect("SELECT * FROM t", "[1 2]", "[2 1]")
}

// Write skew: each transaction reads the row the other writes. Both committing would have no serial order.
func TestWriteSkewIsRejected(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 0), (2, 0)")
	a.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	b.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.expect("SELECT v FROM t WHERE id = 2", "[0]")
	b.expect("SELECT v FROM t WHERE id = 1", "[0]")
	a.exec("UPDATE t SET v = 1 WHERE id = 1")
	b.exec("UPDATE t SET v = 1 WHERE id = 2")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); !isDeadlock(err) {
		t.Fatalf("second: want a deadlock error, got %v", err)
	}
}

func TestCountAllowsConcurrentRowContentUpdate(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "CREATE TABLE log (n INT PRIMARY KEY)", "INSERT INTO t VALUES (1, 0)")
	a.exec("BEGIN")
	a.expect("SELECT COUNT(*) FROM t", "[1]")
	a.exec("INSERT INTO log VALUES (1)")
	b.exec("UPDATE t SET v = 1 WHERE id = 1")
	a.exec("COMMIT")
}

// A transaction that saw a key absent must not commit after another transaction inserted it (a phantom).
func TestPhantomInsertIsRejected(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "CREATE TABLE log (id INT PRIMARY KEY, n INT)", "INSERT INTO t VALUES (1, 0)")
	a.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	b.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.expect("SELECT count(*) FROM t", "[1]")
	a.exec("INSERT INTO log VALUES (1, 1)")
	b.exec("INSERT INTO t VALUES (2, 0)")
	if err := b.commitErr(); err != nil {
		t.Fatalf("inserter: %v", err)
	}
	if err := a.commitErr(); !isDeadlock(err) {
		t.Fatalf("counter: want a deadlock error, got %v", err)
	}
}

// Transactions on different tables of one database commit: they share only the database's catalog, which neither
// writes.
func TestTransactionsOnDifferentTablesCommit(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE x (id INT PRIMARY KEY)", "CREATE TABLE y (id INT PRIMARY KEY)", "CREATE TABLE z (id INT PRIMARY KEY)", "INSERT INTO z VALUES (1)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO x VALUES (1)")
	b.exec("INSERT INTO y VALUES (1)")
	a.expect("SELECT count(*) FROM z", "[1]")
	b.expect("SELECT count(*) FROM z", "[1]")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("second: %v", err)
	}
}
