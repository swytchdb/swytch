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
	"errors"
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/swytchdb/engine/effects"
)

// Session is a client session. Each of its SQL transactions is one engine transaction.
type Session struct {
	*sql.BaseSession
	store *Store
	// current is the session's open transaction. GMS sometimes abandons a transaction without committing or rolling
	// it back (after a planning error), so a new transaction aborts the one it replaces.
	current *txn
}

var (
	_ sql.TransactionSession    = (*Session)(nil)
	_ sql.LifecycleAwareSession = (*Session)(nil)
)

// NewSessionBuilder returns the server's session factory.
func NewSessionBuilder(store *Store, vars *sql.EngineVariables) func(ctx context.Context, conn *mysql.Conn, addr string) (sql.Session, error) {
	return func(ctx context.Context, conn *mysql.Conn, addr string) (sql.Session, error) {
		host, user := "", ""
		if u, ok := conn.UserData.(sql.MysqlConnectionUser); ok {
			host, user = u.Host, u.User
		}
		client := sql.Client{Address: host, User: user, Capabilities: conn.Capabilities}
		return NewSession(sql.NewBaseSessionWithClientServerWithVariables(addr, client, conn.ConnectionID, vars), store), nil
	}
}

// NewSession returns a session over base.
func NewSession(base *sql.BaseSession, store *Store) *Session {
	return &Session{BaseSession: base, store: store}
}

func (s *Session) policy(ctx *sql.Context) (IsolationPolicy, error) {
	level, err := s.GetSessionVariable(ctx, "transaction_isolation")
	if err != nil {
		return IsolationPolicy{}, err
	}
	return policyForLevel(fmt.Sprint(level))
}

// StartTransaction implements sql.TransactionSession.
func (s *Session) StartTransaction(ctx *sql.Context, characteristic sql.TransactionCharacteristic) (sql.Transaction, error) {
	if s.current != nil {
		s.current.rollback()
		s.current = nil
	}
	policy, err := s.policy(ctx)
	if err != nil {
		return nil, err
	}
	t, err := newTxn(s.store.engine, policy, characteristic == sql.ReadOnly)
	if err != nil {
		return nil, err
	}
	s.current = t
	if a := commandAttempt(ctx); a != nil {
		t.ctx.SetTraceCtx(a.traceCtx)
		a.begin(ctx, t)
	}
	tx := &Transaction{t: t}
	if p, ok := ctx.Value(prepareKey{}).(*prepareScope); ok {
		p.ctx, p.tx = ctx, tx
	}
	return tx, nil
}

func (s *Session) end(tx sql.Transaction) *txn {
	t, ok := tx.(*Transaction)
	if !ok || t == nil {
		return nil
	}
	if s.current == t.t {
		s.current = nil
	}
	return t.t
}

// CommitTransaction implements sql.TransactionSession.
func (s *Session) CommitTransaction(ctx *sql.Context, tx sql.Transaction) error {
	t := s.end(tx)
	if t == nil {
		return nil
	}
	a := commandAttempt(ctx)
	if err := t.commit(); err != nil {
		failure := commitError(err)
		if a != nil && a.tx == t {
			// The GMS single-row handler discards Close errors.
			a.commitErr = failure
			a.failedCommit(ctx, t, err)
			failure = a.commitErr
		} else if a != nil {
			// COMMIT can finish a transaction opened by a previous command.
			a.cause, a.connectionID, a.stop = err, ctx.Session.ID(), "explicit_transaction"
		}
		// Detach the ended transaction so the next attempt starts fresh.
		ctx.SetTransaction(nil)
		ctx.SetIgnoreAutoCommit(false)
		return failure
	}
	if a != nil && a.tx == t {
		a.buffer = false
	}
	return nil
}

// Rollback implements sql.TransactionSession.
func (s *Session) Rollback(ctx *sql.Context, tx sql.Transaction) error {
	if t := s.end(tx); t != nil {
		t.rollback()
	}
	return nil
}

func txnOf(tx sql.Transaction) (*txn, error) {
	t, ok := tx.(*Transaction)
	if !ok || t == nil {
		return nil, fmt.Errorf("no transaction")
	}
	return t.t, nil
}

// CreateSavepoint implements sql.TransactionSession.
func (s *Session) CreateSavepoint(ctx *sql.Context, tx sql.Transaction, name string) error {
	t, err := txnOf(tx)
	if err != nil {
		return err
	}
	return t.createSavepoint(name)
}

// RollbackToSavepoint implements sql.TransactionSession.
func (s *Session) RollbackToSavepoint(ctx *sql.Context, tx sql.Transaction, name string) error {
	t, err := txnOf(tx)
	if err != nil {
		return err
	}
	return t.rollbackToSavepoint(name)
}

// ReleaseSavepoint implements sql.TransactionSession.
func (s *Session) ReleaseSavepoint(ctx *sql.Context, tx sql.Transaction, name string) error {
	t, err := txnOf(tx)
	if err != nil {
		return err
	}
	return t.releaseSavepoint(name)
}

// CommandBegin implements sql.LifecycleAwareSession.
func (s *Session) CommandBegin() error {
	if s.store.commands.TryRLock() {
		if !s.store.stopping {
			return nil
		}
		s.store.commands.RUnlock()
	}
	return errors.New("MySQL server shutting down")
}

// CommandEnd implements sql.LifecycleAwareSession.
func (s *Session) CommandEnd() { s.store.commands.RUnlock() }

// Quiesce drains active commands and rejects further work on existing connections.
func (s *Store) Quiesce() {
	s.commands.Lock()
	s.stopping = true
	s.commands.Unlock()
}

// SessionEnd implements sql.LifecycleAwareSession. GMS never rolls back a disconnected client's transaction itself.
func (s *Session) SessionEnd() {
	if s.current != nil {
		s.current.rollback()
		s.current = nil
	}
}

// inTxn runs f in the statement's transaction. Outside a transaction (GMS resolves some names before it starts
// one), f runs in a short read-only transaction of its own, which is aborted afterwards.
func (s *Store) inTxn(ctx *sql.Context, write bool, f func(t *txn, c *effects.Context) error) error {
	if tx := ctx.GetTransaction(); tx != nil {
		t, err := txnOf(tx)
		if err != nil {
			return err
		}
		return t.with(func(c *effects.Context) error {
			if write {
				if t.readOnly {
					return sql.ErrReadOnlyTransaction.New()
				}
				t.wrote = true
			}
			return f(t, c)
		})
	}
	if write {
		return errors.New("a write needs a transaction")
	}
	policy := PolicyRepeatableRead
	if sess, ok := ctx.Session.(*Session); ok {
		if p, err := sess.policy(ctx); err == nil && p.MVCC == MVCCAlways {
			policy = p
		}
	}
	t, err := newTxn(s.engine, policy, true)
	if err != nil {
		return err
	}
	defer t.rollback()
	if a := commandAttempt(ctx); a != nil {
		t.ctx.SetTraceCtx(a.traceCtx)
	}
	return t.with(func(c *effects.Context) error { return f(t, c) })
}
