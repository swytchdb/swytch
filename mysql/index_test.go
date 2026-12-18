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

func TestSecondaryIndexes(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE p (id INT PRIMARY KEY, email VARCHAR(40) COLLATE utf8mb4_0900_ai_ci, age INT, UNIQUE KEY email (email), KEY age (age))")
	c.exec("INSERT INTO p VALUES (1, 'a@x', 30), (2, 'b@x', 20), (3, NULL, 30), (4, NULL, NULL)")
	c.expect("SELECT id FROM p WHERE age = 30 ORDER BY id", "[1]", "[3]")
	c.expect("SELECT id FROM p WHERE age > 20 ORDER BY id", "[1]", "[3]")
	c.expect("SELECT id FROM p WHERE age >= 20 AND age < 30", "[2]")
	c.expect("SELECT id FROM p WHERE age IS NULL", "[4]")
	c.expect("SELECT id FROM p WHERE email = 'B@X'", "[2]")
	c.expect("SELECT id FROM p WHERE id IN (2, 4) ORDER BY id", "[2]", "[4]")
	c.expect("SELECT id FROM p WHERE id > 2 ORDER BY id DESC", "[4]", "[3]")
	c.expectErr("INSERT INTO p VALUES (5, 'a@X', 1)", "duplicate")
	c.exec("INSERT INTO p VALUES (5, NULL, 1)")
	c.exec("UPDATE p SET email = 'c@x' WHERE id = 3")
	c.expect("SELECT id FROM p WHERE email = 'c@x'", "[3]")
	c.expectErr("UPDATE p SET email = 'a@x' WHERE id = 2", "duplicate")
	c.exec("DELETE FROM p WHERE email = 'a@x'")
	c.exec("INSERT INTO p VALUES (6, 'a@x', 1)")
	c.expect("SELECT id FROM p WHERE email LIKE 'a%'", "[6]")

	c.exec("CREATE INDEX age_email ON p (age, email)")
	c.expect("SELECT id FROM p WHERE age = 1 AND email = 'a@x'", "[6]")
	c.expectErr("CREATE UNIQUE INDEX age_unique ON p (age)", "duplicate")
	c.exec("DROP INDEX age_email ON p")
	c.expect("SHOW INDEXES FROM p", "[p 0 PRIMARY 1 id A 0 <nil> <nil>  BTREE   YES <nil>]",
		"[p 0 email 1 email A 0 <nil> <nil> YES BTREE   YES <nil>]",
		"[p 1 age 1 age A 0 <nil> <nil> YES BTREE   YES <nil>]")
}

// With index lookups, updates of different rows read only their own rows, so both commit; updating the same row
// twice still conflicts.
func TestUpdatesThroughIndexLookups(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT, KEY k (k))", "INSERT INTO t VALUES (1, 10, 0), (2, 20, 0)")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("UPDATE t SET v = 1 WHERE k = 10")
	b.exec("UPDATE t SET v = 1 WHERE k = 20")
	if err := a.commitErr(); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("second: %v", err)
	}
	a.expect("SELECT v FROM t", "[1]", "[1]")
}

// Two transactions inserting the same unique secondary key: one aborts. Different keys: both commit.
func TestConcurrentUniqueSecondaryKeys(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, UNIQUE KEY email (email))")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO u VALUES (1, 'x')")
	b.exec("INSERT INTO u VALUES (2, 'y')")
	if err := a.commitErr(); err != nil {
		t.Fatalf("different keys, first: %v", err)
	}
	if err := b.commitErr(); err != nil {
		t.Fatalf("different keys, second: %v", err)
	}

	a.exec("BEGIN")
	b.exec("BEGIN")
	a.exec("INSERT INTO u VALUES (3, 'z')")
	b.exec("INSERT INTO u VALUES (4, 'Z')")
	if err := a.commitErr(); err != nil {
		t.Fatalf("same key, first: %v", err)
	}
	if err := b.commitErr(); !isDeadlock(err) {
		t.Fatalf("same key, second: want a deadlock error, got %v", err)
	}
	a.expect("SELECT id FROM u", "[1]", "[2]", "[3]")
}

// A range read observes its interval: an insert into the range conflicts, an insert outside it does not.
func TestRangeReadPhantoms(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "CREATE TABLE log (id INT PRIMARY KEY)", "INSERT INTO t VALUES (10, 0), (20, 0)")
	a.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	b.exec("SET SESSION transaction_isolation = 'SERIALIZABLE'")
	a.exec("BEGIN")
	b.exec("BEGIN")
	a.expect("SELECT id FROM t WHERE id BETWEEN 10 AND 15", "[10]")
	a.exec("INSERT INTO log VALUES (1)")
	b.exec("INSERT INTO t VALUES (30, 0)")
	if err := b.commitErr(); err != nil {
		t.Fatalf("outside: %v", err)
	}
	if err := a.commitErr(); err != nil {
		t.Fatalf("reader after an insert outside its range: %v", err)
	}

	a.exec("BEGIN")
	b.exec("BEGIN")
	a.expect("SELECT id FROM t WHERE id BETWEEN 10 AND 15", "[10]")
	a.exec("INSERT INTO log VALUES (2)")
	b.exec("INSERT INTO t VALUES (12, 0)")
	if err := b.commitErr(); err != nil {
		t.Fatalf("inside: %v", err)
	}
	if err := a.commitErr(); !isDeadlock(err) {
		t.Fatalf("reader after an insert inside its range: want a deadlock error, got %v", err)
	}
}

func TestStatusIndexMovesRow(t *testing.T) {
	c := newTestServer(t).session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE posts (id BIGINT UNSIGNED PRIMARY KEY, kind VARCHAR(20), status VARCHAR(20), posted DATETIME, KEY listing(kind,status,posted,id))")
	c.exec("INSERT INTO posts VALUES (4,'post','publish','2026-11-13 17:13:27')")
	const list = "SELECT id,status FROM posts WHERE kind='post' ORDER BY id"
	c.expect(list, "[4 publish]")
	c.exec("UPDATE posts SET status='pending' WHERE id=4")
	c.expect(list, "[4 pending]")
	c.exec("UPDATE posts SET status='publish' WHERE id=4")
	c.expect(list, "[4 publish]")
	c.exec("DELETE FROM posts WHERE id=4")
	c.expect(list)
}

func TestBackfilledIndexPreservesRowIdentity(t *testing.T) {
	c := newTestServer(t).session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE entries (id INT PRIMARY KEY, k INT)")
	c.exec("INSERT INTO entries VALUES (1,7),(2,7)")
	c.exec("CREATE INDEX k_idx ON entries(k)")
	c.expect("SELECT id FROM entries WHERE k=7 ORDER BY id", "[1]", "[2]")
	c.exec("UPDATE entries SET k=8 WHERE id=1")
	c.expect("SELECT id FROM entries WHERE k IN (7,8) ORDER BY id", "[1]", "[2]")
	c.exec("DELETE FROM entries WHERE id=2")
	c.expect("SELECT id FROM entries WHERE k=8", "[1]")
}

func TestRowIDFromFramedAddress(t *testing.T) {
	def := &tableDef{addr: tableAddress("posts")}
	id := (&rowIDs{}).next()
	id[len(id)-2], id[len(id)-1] = 0xa7, 0x5c
	addr := rowAddress(def.addr, id)
	if got, err := rowIDOf(def, addr); err != nil || string(got) != string(id) {
		t.Fatalf("decoded %x, %v; want %x", got, err, id)
	}
	for _, bad := range []string{addr[:len(addr)-1], rowAddress(tableAddress("other"), id), rowAddress(def.addr, id[:1]), at(def.addr, "k/"+string(id))} {
		if _, err := rowIDOf(def, bad); err == nil {
			t.Errorf("accepted invalid address %q", bad)
		}
	}
}
