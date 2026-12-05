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
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
)

// A table's AUTO_INCREMENT counter is the next value to hand out. As in MySQL, handing out a value is not part of the
// inserting transaction: values are never handed out twice, and a value whose transaction rolls back is not reused.
// Each allocation is its own short transaction, so concurrent inserters conflict only on the counter, for as long
// as it takes to advance it, never on the rest of their transactions.

const sequenceNextField = "next"

var _ sql.AutoIncrementTable = (*Table)(nil)

// readSequence reads a table's counter node. A table whose counter was never written starts at 1.
func readSequence(c *effects.Context, table string) (*graph.Node[*graph.Composite], uint64, error) {
	addr := sequenceAddress(table)
	node, err := newGraph().GetNode(addr, c, graph.CompositeType)
	if err != nil {
		return nil, 0, err
	}
	if err := observeAll(c, addr); err != nil {
		return nil, 0, err
	}
	next := uint64(1)
	if d := node.Value().Field(sequenceNextField); d != nil {
		next = uint64(d.GetIntVal())
	}
	return node, next, nil
}

func writeSequence(c *effects.Context, node *graph.Node[*graph.Composite], next uint64) error {
	node.Value().ApplyField(sequenceNextField, &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_IntVal{IntVal: int64(next)}})
	return emitNode(c, newGraph(), node, updateKind)
}

// PeekNextAutoIncrementValue implements sql.AutoIncrementGetter.
func (t *Table) PeekNextAutoIncrementValue(ctx *sql.Context) (uint64, error) {
	var next uint64
	err := t.db.store.retry(func(c *effects.Context) (bool, error) {
		var err error
		_, next, err = readSequence(c, t.def.addr)
		return false, err
	})
	if err != nil {
		return 0, err
	}
	return t.clampSequence(ctx, next), nil
}

// clampSequence reports the largest value the column can hold once the counter has passed it, as MySQL does.
func (t *Table) clampSequence(ctx *sql.Context, next uint64) uint64 {
	if t.def.autoIncrement < 0 {
		return next
	}
	col := t.def.schema.Schema[t.def.autoIncrement]
	if _, inRange, err := col.Type.Convert(ctx, next); err == nil && inRange != sql.InRange && next > 0 {
		return next - 1
	}
	return next
}

// GetNextAutoIncrementValue implements sql.AutoIncrementTable. With no value given it hands out the next value;
// a value given at or past the counter moves the counter beyond it.
func (t *Table) GetNextAutoIncrementValue(ctx *sql.Context, given any) (uint64, error) {
	var want uint64
	if given != nil {
		v, _, err := types.Uint64.Convert(ctx, given)
		if err != nil {
			return 0, err
		}
		want = v.(uint64)
	}
	var out uint64
	err := t.db.store.retry(func(c *effects.Context) (bool, error) {
		node, next, err := readSequence(c, t.def.addr)
		if err != nil {
			return false, err
		}
		if given == nil {
			out = next
			if next == ^uint64(0) {
				return false, nil
			}
			return true, writeSequence(c, node, next+1)
		}
		out = want
		if want < next || want == ^uint64(0) {
			return false, nil
		}
		return true, writeSequence(c, node, want+1)
	})
	return out, err
}

// AutoIncrementSetter implements sql.AutoIncrementTable.
func (t *Table) AutoIncrementSetter(*sql.Context) sql.AutoIncrementSetter { return sequenceSetter{t} }

// sequenceSetter sets the counter in the statement's transaction: ALTER TABLE ... AUTO_INCREMENT and TRUNCATE
// change it together with the table.
type sequenceSetter struct{ t *Table }

func (s sequenceSetter) SetAutoIncrementValue(ctx *sql.Context, next uint64) error {
	return s.t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		node, _, err := readSequence(c, s.t.def.addr)
		if err != nil {
			return err
		}
		return writeSequence(c, node, next)
	})
}

// AcquireAutoIncrementLock implements sql.AutoIncrementSetter. Values are unique without it; a statement's values
// are not guaranteed to be consecutive.
func (s sequenceSetter) AcquireAutoIncrementLock(*sql.Context) (func(), error) { return func() {}, nil }

func (s sequenceSetter) Close(*sql.Context) error { return nil }
