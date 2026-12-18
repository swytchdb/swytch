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
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/sqltypes"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/tracing"
	"go.opentelemetry.io/otel/trace"
)

// GMS closes the iterator (and commits) before sending a DML OK packet. Retry
// outside GMS so every attempt binds and executes anew, including prepared
// statement parameters. A multi-query invocation executes only its first statement.
type retryHandler struct{ *server.Handler }

func withRetries(h mysql.Handler) (mysql.Handler, error) {
	return retryHandler{h.(*server.Handler)}, nil
}

func (h retryHandler) ComQuery(ctx context.Context, c *mysql.Conn, q string, send mysql.ResultSpoolFn) error {
	return retryCommand(ctx, send, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
		return h.Handler.ComQuery(ctx, c, q, cb)
	})
}

func (h retryHandler) ComMultiQuery(ctx context.Context, c *mysql.Conn, q string, send mysql.ResultSpoolFn) (rest string, err error) {
	err = retryCommand(ctx, send, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
		var e error
		rest, e = h.Handler.ComMultiQuery(ctx, c, q, cb)
		return e
	})
	return rest, err
}

// GMS begins a transaction to bind COM_STMT_PREPARE but returns no
// iterator to close it. Release only the snapshot opened by this prepare.
// Otherwise the first EXECUTE inherits a stale view from a different command.
type prepareKey struct{}
type prepareScope struct {
	ctx *sql.Context
	tx  *Transaction
}

func (p *prepareScope) close() {
	if p.ctx == nil || p.ctx.GetTransaction() != p.tx || p.ctx.GetIgnoreAutoCommit() {
		return
	}
	if auto, err := plan.IsSessionAutocommit(p.ctx); err == nil && auto {
		p.ctx.Session.(*Session).Rollback(p.ctx, p.tx)
		p.ctx.SetTransaction(nil)
	}
}

func (h retryHandler) ComPrepare(ctx context.Context, c *mysql.Conn, q string, p *mysql.PrepareData) ([]*querypb.Field, error) {
	var scope prepareScope
	defer scope.close()
	return h.Handler.ComPrepare(context.WithValue(ctx, prepareKey{}, &scope), c, q, p)
}

func (h retryHandler) ComStmtExecute(ctx context.Context, c *mysql.Conn, p *mysql.PrepareData, send func(*sqltypes.Result) error) error {
	return retryCommand(ctx, func(r *sqltypes.Result, _ bool) error { return send(r) }, func(ctx context.Context, cb mysql.ResultSpoolFn) error {
		return h.Handler.ComStmtExecute(ctx, c, p, func(r *sqltypes.Result) error { return cb(r, false) })
	})
}

const maxCommandRetries = 20

type attemptKey struct{}

// The wire handler receives translated MySQL errors. Only the committing
// session knows whether the engine actually discarded this attempt.
type attempt struct {
	traceCtx                      context.Context // GMS installs its own root span on the SQL context
	tx                            *txn
	retry                         bool
	buffer                        bool
	commitErr                     error
	rowCount, foundRows, insertID int64
	insertUUID                    any
}

func commandAttempt(ctx context.Context) *attempt {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	return a
}

func (a *attempt) begin(ctx *sql.Context, t *txn) {
	info := ctx.GetLastQueryInfo()
	a.tx = t
	auto, err := plan.IsSessionAutocommit(ctx)
	a.buffer = !ctx.GetIgnoreAutoCommit() && (err != nil || auto)
	a.rowCount = info.RowCount.Load()
	a.foundRows = info.FoundRows.Load()
	a.insertID = info.LastInsertId.Load()
	a.insertUUID = info.LastInsertUUID.Load()
}

func (a *attempt) failedCommit(ctx *sql.Context, t *txn, err error) {
	ambiguous := errors.Is(err, effects.ErrTxnAmbiguous)
	if a.tx != t || ctx.GetIgnoreAutoCommit() || (!ambiguous && !errors.Is(err, effects.ErrTxnAborted)) {
		return
	}
	auto, modeErr := plan.IsSessionAutocommit(ctx)
	if modeErr != nil || !auto {
		return
	}
	// An uncertain certification cannot have committed a SQL change for
	// a pure read. Discard its rows and execute against a fresh snapshot.
	stmt, _, parseErr := sqlparser.ParseOneWithOptions(ctx, ctx.Query(), sql.LoadSqlMode(ctx).ParserOptions())
	if parseErr != nil {
		return
	}
	if _, read := stmt.(sqlparser.SelectStatement); read {
		if t.wrote {
			return
		}
		if !replayable(stmt) {
			a.commitErr = errors.New("read certification failed; statement may have side effects")
			return
		}
		a.commitErr = sql.ErrLockDeadlock.New("read certification failed")
	} else if ambiguous || !replayable(stmt) {
		return
	}
	if ctx.Err() != nil {
		return
	}
	// A discarded insert may have allocated an ID. Leave the sequence
	// advanced but don't expose the failed attempt's ID or row counts.
	info := ctx.GetLastQueryInfo()
	info.RowCount.Store(a.rowCount)
	info.FoundRows.Store(a.foundRows)
	info.LastInsertId.Store(a.insertID)
	info.LastInsertUUID.Store(a.insertUUID)
	ctx.ClearWarnings()
	a.retry = true
}

func replayable(stmt sqlparser.Statement) bool {
	switch n := stmt.(type) {
	case sqlparser.SelectStatement:
		if n.GetInto() != nil {
			return false
		}
	case *sqlparser.Insert:
		if len(n.Returning) > 0 {
			return false
		}
	case *sqlparser.Update:
		if len(n.Returning) > 0 {
			return false
		}
	case *sqlparser.Delete:
		if len(n.Returning) > 0 {
			return false
		}
	default:
		return false
	}
	// Named locks and variable assignments outlive a transaction.
	safe := true
	err := sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch n := node.(type) {
		case *sqlparser.FuncExpr:
			switch strings.ToLower(n.Name.String()) {
			case "last_insert_id":
				if len(n.Exprs) != 0 {
					safe = false
				}
			case "get_lock", "release_lock", "release_all_locks":
				safe = false
			}
		case *sqlparser.SetVarExpr, *sqlparser.Nextval:
			safe = false
		}
		return safe, nil
	}, stmt)
	return err == nil && safe
}

// GMS resets its pooled byte buffer on return (and between cursor
// batches). Result.Copy alone still aliases the raw column bytes.
type resultBatch struct {
	result *sqltypes.Result
	more   bool
}

func copyBatch(r *sqltypes.Result, more bool) resultBatch {
	out := r.Copy()
	out.Info = r.Info
	for _, row := range out.Rows {
		for i, v := range row {
			row[i] = sqltypes.MakeTrusted(v.Type(), bytes.Clone(v.Raw()))
		}
	}
	return resultBatch{out, more}
}

func retryCommand(ctx context.Context, send mysql.ResultSpoolFn, run func(context.Context, mysql.ResultSpoolFn) error) error {
	var span trace.Span
	var traceCtx context.Context
	if tracing.Enabled() {
		traceCtx, span = tracing.Tracer().Start(ctx, "mysql.command")
		traceCtx = trace.ContextWithSpanContext(context.Background(), span.SpanContext())
		defer span.End()
	}
	var a attempt
	ctx = context.WithValue(ctx, attemptKey{}, &a)
	for retries := 0; ; retries++ {
		a = attempt{traceCtx: traceCtx}
		var batches []resultBatch
		sent := false
		err := run(ctx, func(r *sqltypes.Result, more bool) error {
			// Full batches arrive before Close. A small final result arrives
			// after commit and can go straight to the client without copying.
			if a.commitErr != nil {
				return a.commitErr
			}
			if (a.buffer && (len(r.Fields) != 0 || len(r.Rows) != 0)) || len(batches) != 0 {
				batches = append(batches, copyBatch(r, more))
				return nil
			}
			sent = true
			return send(r, more)
		})
		if err == nil {
			err = a.commitErr
		}
		if err == nil {
			if a.buffer && len(batches) != 0 {
				return errors.New("autocommit result was not certified")
			}
			for _, b := range batches {
				if err := send(b.result, b.more); err != nil {
					return err
				}
			}
			return nil
		}
		if sent || !a.retry || retries >= maxCommandRetries || ctx.Err() != nil {
			return err
		}
		if span != nil {
			span.AddEvent("autocommit.retry")
		}
		batches = nil
		// Break up repeated collisions between writers of the same row.
		// Leave the first retry immediate and cap the delay at 512ms.
		if retries > 0 {
			window := time.Millisecond << min(retries-1, 9)
			select {
			case <-ctx.Done():
				return err
			case <-time.After(rand.N(window)):
			}
		}
	}
}
