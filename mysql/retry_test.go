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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/swytchdb/engine/effects"
)

// Let b win between the first attempt's execution and its iterator close.
// The second execution must see b's write, even if it changes the affected count.
func TestAutocommitReexecutesAfterConflict(t *testing.T) {
	for _, tc := range []struct {
		query    string
		want     string
		affected uint64
	}{
		{"UPDATE t SET v=v+1 WHERE id=1", "[11]", 1},
		{"UPDATE t SET v=5 WHERE v=0", "[10]", 0},
		{"DELETE FROM t WHERE v=0", "[10]", 0},
		{"INSERT INTO t VALUES (1, 2) ON DUPLICATE KEY UPDATE v=v+VALUES(v)", "[12]", 2},
	} {
		t.Run(tc.query, func(t *testing.T) {
			a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 0)")
			calls, sends := 0, 0
			err := retryCommand(t.Context(), func(r *sqltypes.Result, more bool) error {
				sends++
				if r.RowsAffected != tc.affected {
					t.Fatalf("affected %d, want %d", r.RowsAffected, tc.affected)
				}
				return nil
			}, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
				calls++
				c := a.ctx.WithContext(ctx).WithQuery(tc.query)
				_, it, _, err := a.s.engine.Query(c, tc.query)
				if err != nil {
					return err
				}
				row, err := it.Next(c)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = it.Next(c); err != io.EOF {
					t.Fatalf("expected EOF, got %v", err)
				}
				if calls == 1 {
					b.exec("UPDATE t SET v=10 WHERE id=1")
				}
				if err = it.Close(c); err != nil {
					return err
				}
				return cb(&sqltypes.Result{RowsAffected: row[0].(types.OkResult).RowsAffected}, false)
			})
			if err != nil || calls != 2 || sends != 1 {
				t.Fatalf("attempts=%d sends=%d err=%v", calls, sends, err)
			}
			b.expect("SELECT v FROM t", tc.want)
		})
	}
}

func TestAutocommitAbortDiagnostic(t *testing.T) {
	a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 0)")
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)

	const q = "UPDATE t SET v=123456 WHERE id=1"
	err := retryCommand(t.Context(), func(*sqltypes.Result, bool) error {
		t.Fatal("sent a result for a failed update")
		return nil
	}, func(ctx context.Context, _ mysql.ResultSpoolFn) error {
		c := a.ctx.WithContext(ctx).WithQuery(q)
		_, it, _, err := a.s.engine.Query(c, q)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := it.Next(c); err != nil {
			t.Fatal(err)
		}
		if _, err := it.Next(c); err != io.EOF {
			t.Fatalf("expected EOF, got %v", err)
		}
		b.exec("UPDATE t SET v=v+1 WHERE id=1")
		return it.Close(c)
	})
	if err == nil || !sql.ErrLockDeadlock.Is(err) {
		t.Fatalf("client error: %v", err)
	}
	var messages []map[string]any
	for dec := json.NewDecoder(&logs); dec.More(); {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			t.Fatal(err)
		}
		if m["msg"] == "mysql transaction failed" {
			messages = append(messages, m)
		}
	}
	if len(messages) != 1 {
		t.Fatalf("got %d terminal warnings", len(messages))
	}
	m := messages[0]
	counts, _ := m["competitor_counts"].(map[string]any)
	if m["stop"] != "retry_limit" || m["attempts"] != float64(33) || m["retries"] != float64(32) ||
		m["txn"] == nil || m["stage"] == nil || m["reason"] == nil || len(counts) != 33 ||
		counts[fmt.Sprint(m["competing_txn"])] != float64(1) || strings.Contains(fmt.Sprint(m), "UPDATE t") {
		t.Fatalf("unexpected abort diagnostic: %v", m)
	}
	b.expect("SELECT v FROM t", "[33]")
}

func TestAutocommitRetryEligibility(t *testing.T) {
	s := newTestServer(t).session()
	const update = "UPDATE t SET v=1"
	for _, tc := range []struct {
		query string
		err   error
		want  bool
	}{
		{"SELECT v FROM t WHERE id=?", effects.ErrTxnAborted, true},
		{"SELECT v FROM t UNION SELECT v FROM u", effects.ErrTxnAmbiguous, true},
		{"SELECT GET_LOCK('x',1)", effects.ErrTxnAmbiguous, false},
		{"SELECT LAST_INSERT_ID(1)", effects.ErrTxnAmbiguous, false},
		{"SELECT v INTO @v FROM t", effects.ErrTxnAmbiguous, false},
		{update, effects.ErrTxnAborted, true},
		{"UPDATE t SET v=? WHERE id=?", effects.ErrTxnAborted, true},
		{"COMMIT", effects.ErrTxnAborted, false},
		{"ALTER TABLE t ADD x INT", effects.ErrTxnAborted, false},
		{"UPDATE t SET v=GET_LOCK('x',1)", effects.ErrTxnAborted, false},
		{update, effects.ErrTxnAmbiguous, false},
		{update, errors.Join(effects.ErrTxnAmbiguous, effects.ErrTxnAborted), false},
		{update, errors.New("other"), false},
	} {
		c := s.ctx.WithQuery(tc.query)
		tx := &txn{}
		var a attempt
		a.begin(c, tx)
		a.failedCommit(c, tx, tc.err)
		if a.retry != tc.want {
			t.Errorf("%s %v: retry=%v", tc.query, tc.err, a.retry)
		}
	}
	for _, q := range []string{"BEGIN", "SET autocommit=0"} {
		c := s.s.session()
		c.exec(q)
		tx := &txn{}
		var a attempt
		a.begin(c.ctx, tx)
		a.failedCommit(c.ctx.WithQuery(update), tx, effects.ErrTxnAborted)
		if a.retry {
			t.Errorf("retried inside %s", q)
		}
		c.exec("ROLLBACK")
	}
}

func TestAutocommitRetriesUncertifiedSelect(t *testing.T) {
	c := newTestServer(t).session().ctx.WithQuery("SELECT option_value FROM wp_options WHERE option_name = 'cookie_consent_template' LIMIT 1")
	calls, sends := 0, 0
	err := retryCommand(t.Context(), func(*sqltypes.Result, bool) error {
		sends++
		return nil
	}, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
		calls++
		a := commandAttempt(ctx)
		tx := &txn{}
		a.begin(c, tx)
		if calls == 1 {
			a.failedCommit(c, tx, effects.ErrTxnAmbiguous)
			if a.commitErr == nil || errors.Is(a.commitErr, effects.ErrTxnAmbiguous) {
				t.Fatalf("read certification error = %v", a.commitErr)
			}
		}
		// The single-row handler can call back even after a failed Close.
		return cb(&sqltypes.Result{}, false)
	})
	if err != nil || calls != 2 || sends != 1 {
		t.Fatalf("attempts=%d sends=%d err=%v", calls, sends, err)
	}
}

func TestAutocommitBuffersUntilCertification(t *testing.T) {
	c := newTestServer(t).session().ctx.WithQuery("SELECT v FROM t")
	calls, sends := 0, 0
	certified := false
	err := retryCommand(t.Context(), func(r *sqltypes.Result, more bool) error {
		if !certified || calls != 2 || len(r.Rows) != 128 || !more {
			t.Fatalf("premature or malformed batch on attempt %d", calls)
		}
		for _, row := range r.Rows {
			if row[0].Raw()[0] != byte(sends+1) {
				t.Fatal("buffered value lost or out of order")
			}
		}
		sends++
		return nil
	}, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
		calls++
		a := commandAttempt(ctx)
		tx := &txn{}
		a.begin(c, tx)
		raw := []byte{0}
		for batch := byte(1); batch <= 2; batch++ {
			raw[0] = batch
			r := &sqltypes.Result{Rows: make([][]sqltypes.Value, 128)}
			for i := range r.Rows {
				r.Rows[i] = []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.VarBinary, raw)}
			}
			if err := cb(r, true); err != nil {
				return err
			}
		}
		raw[0] = 0
		if calls == 1 {
			a.failedCommit(c, tx, effects.ErrTxnAmbiguous)
			return a.commitErr
		}
		a.buffer = false
		certified = true
		return nil
	})
	if err != nil || calls != 2 || sends != 2 {
		t.Fatalf("attempts=%d sends=%d err=%v", calls, sends, err)
	}
}

func TestAutocommitHandlerCertifiesBeforeFirstBatch(t *testing.T) {
	a, _ := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY)")
	s := a.s
	var handler mysql.Handler
	srv, err := server.NewServerWithHandler(server.Config{Protocol: "tcp", Address: "127.0.0.1:0", DisableConnectionWatcher: true}, s.engine, sql.ContextFactoryWithVariables(s.vars), NewSessionBuilder(s.store, s.vars), nil, func(h mysql.Handler) (mysql.Handler, error) {
		handler, _ = withRetries(h)
		return handler, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	conn := &mysql.Conn{Conn: left, ConnectionID: 42}
	handler.NewConnection(conn)
	defer handler.ConnectionClosed(conn)
	ctx, err := srv.SessionManager().NewContextWithQuery(t.Context(), conn, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx.SetCurrentDatabase("db")
	values := make([]string, 257)
	for i := range values {
		values[i] = fmt.Sprintf("(%d)", i)
	}
	a.exec("INSERT INTO t VALUES " + strings.Join(values, ","))
	for _, limit := range []int{127, 128, 256, 257} {
		got := 0
		err = handler.ComQuery(t.Context(), conn, fmt.Sprintf("SELECT id FROM t ORDER BY id LIMIT %d", limit), func(r *sqltypes.Result, more bool) error {
			if ctx.GetTransaction() != nil {
				return errors.New("rows exposed before commit")
			}
			for _, row := range r.Rows {
				if string(row[0].Raw()) != fmt.Sprint(got) {
					return fmt.Errorf("row %d: %s", got, row[0].Raw())
				}
				got++
			}
			return nil
		})
		if err != nil || got != limit {
			t.Fatalf("limit=%d rows=%d err=%v", limit, got, err)
		}
	}
}

func TestAutocommitRetryStops(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{
		{"sent", 1}, {"canceled", 1}, {"exhausted", 33}, {"ordinary error", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			failure := errors.New("failure")
			err := retryCommand(ctx, func(*sqltypes.Result, bool) error { return nil }, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
				calls++
				commandAttempt(ctx).retry = tc.name != "ordinary error"
				switch tc.name {
				case "sent":
					if err := cb(&sqltypes.Result{}, false); err != nil {
						return err
					}
				case "canceled":
					cancel()
				}
				return failure
			})
			if err != failure || calls != tc.want {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

// An aborted insert must not change the connection's LAST_INSERT_ID(),
// even when the successful retry ends up updating an existing row.
func TestAutocommitRetryRestoresQueryInfo(t *testing.T) {
	c := newTestServer(t).session().ctx.WithQuery("INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE id=1")
	info := c.GetLastQueryInfo()
	info.LastInsertId.Store(17)
	info.RowCount.Store(2)
	info.FoundRows.Store(12)
	var a attempt
	tx := &txn{}
	a.begin(c, tx)
	info.LastInsertId.Store(23)
	info.RowCount.Store(1)
	info.FoundRows.Store(1)
	a.failedCommit(c, tx, effects.ErrTxnAborted)
	if !a.retry || info.LastInsertId.Load() != 17 || info.RowCount.Load() != 2 || info.FoundRows.Load() != 12 {
		t.Fatal("discarded attempt leaked into session state")
	}
}

func TestPrepareSnapshotLifetime(t *testing.T) {
	for _, mode := range []string{"autocommit", "BEGIN", "SET autocommit=0"} {
		t.Run(mode, func(t *testing.T) {
			a, b := setupTwo(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)", "INSERT INTO t VALUES (1, 0)")
			if mode != "autocommit" {
				a.exec(mode)
			}
			var scope prepareScope
			c := a.ctx.WithContext(context.WithValue(t.Context(), prepareKey{}, &scope))
			const query = "UPDATE t SET v=v+1 WHERE id=?"
			if _, err := a.s.engine.PrepareQuery(c, query); err != nil {
				t.Fatal(err)
			}
			before := c.GetTransaction()
			if before == nil {
				t.Fatal("expected prepare to use a transaction")
			}
			scope.close()
			if mode != "autocommit" {
				if c.GetTransaction() != before {
					t.Fatal("lost caller transaction")
				}
				a.exec("ROLLBACK")
				return
			}
			if c.GetTransaction() != nil {
				t.Fatal("prepare left its transaction open")
			}
			b.exec("UPDATE t SET v=10")
			a.exec("UPDATE t SET v=v+1 WHERE id=1")
			b.expect("SELECT v FROM t", "[11]")
		})
	}
}
