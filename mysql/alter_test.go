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

func TestAlterColumns(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE a (id INT PRIMARY KEY, n INT, s VARCHAR(10), KEY ns (n, s))")
	c.exec("INSERT INTO a VALUES (1, 10, 'x'), (2, 20, 'y')")

	c.exec("ALTER TABLE a ADD COLUMN z INT NOT NULL DEFAULT 7 AFTER id")
	c.expect("SELECT * FROM a", "[1 7 10 x]", "[2 7 20 y]")
	c.exec("ALTER TABLE a RENAME COLUMN z TO w")
	c.expect("SELECT w FROM a WHERE id = 2", "[7]")

	c.exec("ALTER TABLE a MODIFY COLUMN n BIGINT")
	c.expect("SELECT id FROM a WHERE n = 20", "[2]")
	c.exec("ALTER TABLE a MODIFY COLUMN n VARCHAR(5)")
	c.expect("SELECT id, n FROM a WHERE n = '10'", "[1 10]")

	c.exec("ALTER TABLE a DROP COLUMN s")
	c.expect("SELECT * FROM a", "[1 7 10]", "[2 7 20]")
	c.expect("SELECT id FROM a WHERE n = '20'", "[2]")
	c.expect("SHOW INDEXES FROM a", "[a 0 PRIMARY 1 id A 0 <nil> <nil>  BTREE   YES <nil>]", "[a 1 ns 1 n A 0 <nil> <nil> YES BTREE   YES <nil>]")

	// A type change that makes two values equal violates a unique key.
	c.exec("CREATE TABLE u (id INT PRIMARY KEY, f DOUBLE, UNIQUE KEY f (f))")
	c.exec("INSERT INTO u VALUES (1, 1.2), (2, 1.4)")
	c.expectErr("ALTER TABLE u MODIFY COLUMN f INT", "duplicate")
	c.expect("SELECT f FROM u ORDER BY id", "[1.2]", "[1.4]")

	// Keyless tables still find rows by value after their columns change.
	c.exec("CREATE TABLE k (a INT, b VARCHAR(5))")
	c.exec("INSERT INTO k VALUES (1, 'p'), (1, 'p'), (2, 'q')")
	c.exec("ALTER TABLE k ADD COLUMN c INT")
	c.exec("DELETE FROM k WHERE b = 'q'")
	c.exec("ALTER TABLE k DROP COLUMN b")
	c.exec("UPDATE k SET c = 3 LIMIT 1")
	c.expect("SELECT * FROM k ORDER BY c", "[1 <nil>]", "[1 3]")
}
