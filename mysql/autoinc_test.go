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

import "testing"

func TestAutoIncrement(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE a (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(5))")
	c.exec("INSERT INTO a (v) VALUES ('x'), ('y')")
	c.expect("SELECT * FROM a", "[1 x]", "[2 y]")
	c.expect("SELECT LAST_INSERT_ID()", "[1]")
	c.exec("INSERT INTO a VALUES (10, 'z')")
	c.exec("INSERT INTO a (v) VALUES ('w')")
	c.expect("SELECT id FROM a WHERE v = 'w'", "[11]")

	// A rolled-back value is not handed out again.
	c.exec("BEGIN")
	c.exec("INSERT INTO a (v) VALUES ('r')")
	c.exec("ROLLBACK")
	c.exec("INSERT INTO a (v) VALUES ('q')")
	c.expect("SELECT id FROM a WHERE v = 'q'", "[13]")

	c.exec("ALTER TABLE a AUTO_INCREMENT = 100")
	c.exec("INSERT INTO a (v) VALUES ('h')")
	c.expect("SELECT id FROM a WHERE v = 'h'", "[100]")

	c.exec("TRUNCATE TABLE a")
	c.exec("INSERT INTO a (v) VALUES ('t')")
	c.expect("SELECT * FROM a", "[1 t]")

	c.exec("CREATE TABLE b (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT = 50")
	c.exec("INSERT INTO b (v) VALUES (1)")
	c.expect("SELECT id FROM b", "[50]")
}

// Concurrent inserters into an AUTO_INCREMENT table receive different values and both commit.
func TestConcurrentAutoIncrementInserts(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO t (v) VALUES (1)")
	b.exec("INSERT INTO t (v) VALUES (2)")
	a.exec("INSERT INTO t (v) VALUES (3)")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("second: %v", err)
	}
	a.expect("SELECT id, v FROM t", "[1 1]", "[2 2]", "[3 3]")
}

func TestAutoIncrementStatementReservations(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
	a.exec("BEGIN")
	a.exec("INSERT INTO t VALUES (10,1),(NULL,2),(12,3),(NULL,4)")
	// The last row used 13 from [13,17). A second session starts after
	// the entire reservation, even while the first transaction is open.
	b.exec("INSERT INTO t (v) VALUES (5),(6)")
	b.expect("SELECT id FROM t ORDER BY id", "[17]", "[18]")
	a.exec("ROLLBACK")
	// Earlier explicit IDs may still be inserted, but they do not grant
	// ownership of any part of another statement's reserved range.
	a.exec("INSERT INTO t VALUES (2,7),(3,8),(NULL,9)")
	a.expect("SELECT id FROM t ORDER BY id", "[2]", "[3]", "[17]", "[18]", "[20]")
}

func TestAutoIncrementReservationAtColumnLimit(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE t (id TINYINT UNSIGNED AUTO_INCREMENT PRIMARY KEY) AUTO_INCREMENT=252")
	c.exec("INSERT INTO t VALUES (NULL),(NULL),(NULL),(NULL)")
	c.expect("SELECT id FROM t ORDER BY id", "[252]", "[253]", "[254]", "[255]")
}
