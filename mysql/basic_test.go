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
	"context"
	"fmt"
	"io"
	"testing"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/swytchdb/engine/effects"
)

type testServer struct {
	t      *testing.T
	store  *Store
	engine *sqle.Engine
	vars   *sql.EngineVariables
}

func newTestServer(t *testing.T) *testServer {
	t.Helper()
	eng := effects.NewEngine(effects.EngineConfig{DefaultMode: effects.SafeMode, BuildVersion: "1.8.0"})
	t.Cleanup(func() { _ = eng.Close() })
	store := NewStore(eng)
	if err := store.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	engine, vars := NewSQLEngine(store)
	return &testServer{t: t, store: store, engine: engine, vars: vars}
}

// session is one client connection.
type session struct {
	s   *testServer
	ctx *sql.Context
}

func (s *testServer) session() *session {
	base := sql.NewBaseSessionWithClientServerWithVariables("test", sql.Client{User: "root", Address: "localhost"}, 1, s.vars)
	sess := NewSession(base, s.store)
	ctx := sql.NewContext(context.Background(), sql.WithSession(sess), sql.WithEngineVariables(s.vars))
	return &session{s: s, ctx: ctx}
}

// query runs q and returns its rows formatted, or its error.
func (c *session) query(q string) ([]string, error) {
	_, iter, _, err := c.s.engine.Query(c.ctx, q)
	if err != nil {
		return nil, err
	}
	var out []string
	for {
		row, err := iter.Next(c.ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = iter.Close(c.ctx)
			return nil, err
		}
		out = append(out, fmt.Sprint(row))
	}
	return out, iter.Close(c.ctx)
}

func (c *session) exec(q string) {
	c.s.t.Helper()
	if _, err := c.query(q); err != nil {
		c.s.t.Fatalf("%s: %v", q, err)
	}
}

func (c *session) expect(q string, want ...string) {
	c.s.t.Helper()
	got, err := c.query(q)
	if err != nil {
		c.s.t.Fatalf("%s: %v", q, err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		c.s.t.Fatalf("%s:\n got %v\nwant %v", q, got, want)
	}
}

func (c *session) expectErr(q string, contains string) {
	c.s.t.Helper()
	_, err := c.query(q)
	if err == nil {
		c.s.t.Fatalf("%s: expected an error containing %q", q, contains)
	}
	if !containsFold(err.Error(), contains) {
		c.s.t.Fatalf("%s: error %q does not contain %q", q, err, contains)
	}
}

func containsFold(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexFold(s, sub) >= 0)
}

func indexFold(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if equalFold(s[i:i+len(sub)], sub) {
			return i
		}
	}
	return -1
}

func equalFold(a, b string) bool {
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

func TestBasicTableLifecycle(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE shop")
	c.exec("USE shop")
	c.exec("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(20), price DECIMAL(10,2))")
	c.exec("INSERT INTO items VALUES (2, 'pear', 1.50), (1, 'apple', 0.99), (3, NULL, NULL)")
	c.expect("SELECT * FROM items", "[1 apple 0.99]", "[2 pear 1.50]", "[3 <nil> <nil>]")
	c.exec("UPDATE items SET name = 'plum', price = 2.25 WHERE id = 3")
	c.expect("SELECT name, price FROM items WHERE id = 3", "[plum 2.25]")
	c.exec("UPDATE items SET id = 10 WHERE id = 1")
	c.expect("SELECT id FROM items", "[2]", "[3]", "[10]")
	c.exec("DELETE FROM items WHERE id = 2")
	c.expect("SELECT id, name FROM items", "[3 plum]", "[10 apple]")
	c.expectErr("INSERT INTO items VALUES (3, 'dup', 0)", "duplicate")
	c.expect("SHOW TABLES", "[items]")

	// Another session sees committed data.
	d := s.session()
	d.exec("USE shop")
	d.expect("SELECT count(*) FROM items", "[2]")
}

func TestTransactions(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	c.exec("INSERT INTO t VALUES (1, 1)")

	c.exec("BEGIN")
	c.exec("INSERT INTO t VALUES (2, 2)")
	c.expect("SELECT id FROM t", "[1]", "[2]")
	d := s.session()
	d.exec("USE db")
	d.expect("SELECT id FROM t", "[1]")
	c.exec("ROLLBACK")
	c.expect("SELECT id FROM t", "[1]")

	c.exec("BEGIN")
	c.exec("INSERT INTO t VALUES (3, 3)")
	c.exec("SAVEPOINT s1")
	c.exec("INSERT INTO t VALUES (4, 4)")
	c.exec("ROLLBACK TO SAVEPOINT s1")
	c.exec("COMMIT")
	d.expect("SELECT id FROM t", "[1]", "[3]")

	// A failed statement in an explicit transaction leaves the earlier statements.
	c.exec("BEGIN")
	c.exec("INSERT INTO t VALUES (5, 5)")
	c.expectErr("INSERT INTO t VALUES (6, 6), (1, 1)", "duplicate")
	c.exec("COMMIT")
	d.expect("SELECT id FROM t", "[1]", "[3]", "[5]")
}

func TestKeylessTable(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec("CREATE TABLE k (a INT, b VARCHAR(10))")
	c.exec("INSERT INTO k VALUES (1, 'x'), (1, 'x'), (2, 'y')")
	c.expect("SELECT * FROM k", "[1 x]", "[1 x]", "[2 y]")
	c.exec("DELETE FROM k WHERE a = 1 LIMIT 1")
	c.expect("SELECT * FROM k", "[1 x]", "[2 y]")
	c.exec("UPDATE k SET b = 'z' WHERE a = 2")
	c.expect("SELECT * FROM k", "[1 x]", "[2 z]")
}

func TestColumnExpressions(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE db")
	c.exec("USE db")
	c.exec(`CREATE TABLE e (
		id INT PRIMARY KEY,
		s VARCHAR(10) NOT NULL DEFAULT '',
		n INT DEFAULT (1 + 1),
		d INT AS (id * 10) STORED,
		v INT AS (id + 1) VIRTUAL,
		u TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP)`)
	c.exec("INSERT INTO e (id) VALUES (1)")
	c.expect("SELECT id, s, n, d, v, u IS NOT NULL FROM e", "[1  2 10 2 true]")
	c.exec("UPDATE e SET id = 3")
	c.expect("SELECT id, d, v FROM e", "[3 30 4]")
	c.expect("SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'e' AND COLUMN_NAME IN ('s', 'u') ORDER BY 1",
		"[s ]", "[u CURRENT_TIMESTAMP]")
}
