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
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	"github.com/swytchdb/engine/keytrie"
)

// txn is one SQL transaction: one engine Context, whose transaction makes every row, index and catalog change of
// the SQL transaction atomic.
//
// GMS can use a transaction from two goroutines at once (it evaluates GROUP BY on a second goroutine while the first
// still reads), and an engine Context is not safe for concurrent use. mu protects the Context's own state and is
// held only for single engine calls. It orders nothing between transactions: conflicts between transactions are
// the engine's to detect.
type txn struct {
	engine    *effects.Engine
	rowDeltas map[string]int64
	mu        sync.Mutex
	ctx       *effects.Context
	policy    IsolationPolicy
	readOnly  bool
	// Table statistics can be sampled until the first write.
	wrote bool
	done  bool
	// savepoints are the user's and GMS's named savepoints, oldest first.
	savepoints      []namedSavepoint
	sequenceEditors []*editor // active insert editors, innermost last
}

type transactionSavepoint struct {
	context   *effects.ContextSavepoint
	rowDeltas map[string]int64
}

func (t *txn) savepoint() transactionSavepoint {
	return transactionSavepoint{t.ctx.TakeSavepoint(), maps.Clone(t.rowDeltas)}
}

func (t *txn) restore(sp transactionSavepoint) {
	t.ctx.RestoreSavepoint(sp.context)
	t.rowDeltas = maps.Clone(sp.rowDeltas)
}

func (t *txn) changeRowCount(table string, delta int64) {
	if t.rowDeltas == nil {
		t.rowDeltas = make(map[string]int64)
	}
	t.rowDeltas[table] += delta
}

type namedSavepoint struct {
	name string
	sp   transactionSavepoint
}

// Transaction is the sql.Transaction of a session.
type Transaction struct {
	t *txn
}

var _ sql.Transaction = (*Transaction)(nil)

func (tx *Transaction) String() string   { return "swytch transaction" }
func (tx *Transaction) IsReadOnly() bool { return tx.t.readOnly }

func newTxn(engine *effects.Engine, policy IsolationPolicy, readOnly bool) (*txn, error) {
	if policy.MVCC != MVCCAlways {
		// The engine pins a transaction's view when it begins, and can't re-pin it. Running these levels with a
		// transaction-wide view would quietly give them different semantics, so they are refused instead.
		return nil, fmt.Errorf("transaction isolation level %s is not supported yet: it needs a statement-scoped read view, which the storage engine does not provide", policy.Name)
	}
	t := &txn{engine: engine, ctx: engine.NewContext(), policy: policy, readOnly: readOnly}
	if policy.Name == PolicyRepeatableRead.Name {
		t.ctx.SetTxnOpts(effects.ContextWith(effects.MysqlRepeatableRead...))
	} else {
		t.ctx.SetTxnOpts(effects.ContextWith(effects.MysqlSerializable...))
	}
	t.ctx.BeginTx()
	return t, nil
}

// with runs f with exclusive use of the transaction's Context.
func (t *txn) with(f func(c *effects.Context) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return errTransactionDone
	}
	return f(t.ctx)
}

var errTransactionDone = errors.New("the transaction has already ended")

// read returns the value at addr as this transaction sees it, and records the read. When the policy observes tag,
// the read is also recorded as an observation of the whole value. Observations of the same value by concurrent
// transactions commute; a concurrent write of the value conflicts with them.
func read(c *effects.Context, policy IsolationPolicy, tag, addr string) (*pb.ReducedEffect, []effects.Tip, error) {
	state, tips, err := c.ReadForPredicate(addr)
	if err != nil {
		return nil, nil, err
	}
	if err := observe(c, policy, tag, addr); err != nil {
		return nil, nil, err
	}
	return state, tips, nil
}

func addressed(addr string) *pb.Effect {
	address := []byte(addr)
	return &pb.Effect{Key: keytrie.WireKeyBytes(address), IKey: address}
}

// observeAll records that the transaction depends on the whole value at addr.
func observeAll(c *effects.Context, addr string) error {
	e := addressed(addr)
	e.Kind = &pb.Effect_Observation{Observation: &pb.ObservationEffect{Predicate: &pb.Predicate{Kind: pb.Predicate_BOOL, BoolVal: true}}}
	return c.Emit(e)
}

// describeWrite records that the transaction changes the value at addr. A key that carries predicate evidence is
// validated only against that evidence, so every write of a value that others observe must be described.
func describeWrite(c *effects.Context, addr string, kind pb.RowWriteEffect_Kind) error {
	e := addressed(addr)
	e.Kind = &pb.Effect_RowWrite{RowWrite: &pb.RowWriteEffect{Kind: kind}}
	return c.Emit(e)
}

// emitNodes publishes graph nodes written by the transaction, each with a description of its write.
func emitNodes(c *effects.Context, g *graph.Graph, writes map[string]pb.RowWriteEffect_Kind) error {
	if err := g.Flush(c); err != nil {
		return err
	}
	for addr, kind := range writes {
		if err := describeWrite(c, addr, kind); err != nil {
			return err
		}
	}
	return nil
}

// newGraph returns a graph handle for reading and writing nodes at complete addresses. It has no descriptor, and
// emits nothing for one.
func newGraph() *graph.Graph {
	g, err := graph.GraphFromSnapshot(rootAddress, nil, nil)
	if err != nil {
		panic(err)
	}
	return g
}

func (t *txn) commit() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return nil
	}
	t.done = true
	// Reads record dependencies that must be certified even without a SQL write.
	if err := t.ctx.Flush(); err != nil {
		// A failed Flush can leave the Context outside its transaction with writes still pending.
		t.ctx.Abort()
		return err
	}
	if len(t.rowDeltas) != 0 {
		// Publish all table deltas in one nontransactional flush. SQL has
		// already committed, so a statistics failure only leaves an estimate stale.
		stats := t.engine.NewContext()
		for table, delta := range t.rowDeltas {
			if delta != 0 {
				_ = emitCardinality(stats, table, pb.MergeRule_ADDITIVE_INT, delta)
			}
		}
		_ = stats.Flush()
	}
	return nil
}

func (t *txn) rollback() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return
	}
	t.done = true
	t.ctx.Abort()
}

// commitError maps an engine commit failure to the error MySQL clients expect.
func commitError(err error) error {
	switch {
	case errors.Is(err, effects.ErrTxnAmbiguous):
		// The commit may or may not have happened. This must not look retryable.
		return fmt.Errorf("the transaction's outcome is unknown; it may have committed: %w", err)
	case errors.Is(err, effects.ErrTxnAborted):
		// A conflicting transaction committed first. MySQL clients retry deadlocks (1213); nothing was published.
		return sql.ErrLockDeadlock.New(err.Error())
	default:
		return err
	}
}

func (t *txn) createSavepoint(name string) error {
	return t.with(func(c *effects.Context) error {
		t.dropSavepoint(name)
		t.savepoints = append(t.savepoints, namedSavepoint{name: name, sp: t.savepoint()})
		return nil
	})
}

func (t *txn) findSavepoint(name string) int {
	for i := len(t.savepoints) - 1; i >= 0; i-- {
		if fold(t.savepoints[i].name) == fold(name) {
			return i
		}
	}
	return -1
}

func (t *txn) dropSavepoint(name string) {
	if i := t.findSavepoint(name); i >= 0 {
		t.savepoints = append(t.savepoints[:i], t.savepoints[i+1:]...)
	}
}

// rollbackToSavepoint discards everything the transaction wrote after the savepoint, and the savepoints made after
// it. The savepoint itself remains.
func (t *txn) rollbackToSavepoint(name string) error {
	return t.with(func(c *effects.Context) error {
		i := t.findSavepoint(name)
		if i < 0 {
			return sql.ErrSavepointDoesNotExist.New(name)
		}
		t.restore(t.savepoints[i].sp)
		t.savepoints = t.savepoints[:i+1]
		return nil
	})
}

func (t *txn) releaseSavepoint(name string) error {
	return t.with(func(c *effects.Context) error {
		i := t.findSavepoint(name)
		if i < 0 {
			return sql.ErrSavepointDoesNotExist.New(name)
		}
		t.savepoints = t.savepoints[:i]
		return nil
	})
}

const (
	insertKind = pb.RowWriteEffect_INSERT
	updateKind = pb.RowWriteEffect_UPDATE
	deleteKind = pb.RowWriteEffect_DELETE
)

// writesOf describes one node write.
func writesOf(addr string, kind pb.RowWriteEffect_Kind) map[string]pb.RowWriteEffect_Kind {
	return map[string]pb.RowWriteEffect_Kind{addr: kind}
}

type pbRowWriteKind = pb.RowWriteEffect_Kind
