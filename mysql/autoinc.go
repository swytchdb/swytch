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
// Each reservation is its own short transaction, so concurrent inserters conflict only on the counter, for as long
// as it takes to advance it, never on the rest of their transactions.

const sequenceNextField = "next"

var _ sql.AutoIncrementTable = (*Table)(nil)

// readSequence reads a table's counter node. A table whose counter was never written starts at 1.
func readSequence(c *effects.Context, table string) (*graph.Node[*graph.Composite], uint64, error) {
	addr := sequenceAddress(table)
	node, err := newGraph().GetNodeForPredicate(addr, c, graph.CompositeType)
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
	err := t.db.store.retry(ctx, func(c *effects.Context) (bool, error) {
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
	if tx, ok := ctx.GetTransaction().(*Transaction); ok {
		var out uint64
		err := tx.t.with(func(*effects.Context) error {
			var block *sequenceBlock
			for i := len(tx.t.sequenceEditors) - 1; i >= 0; i-- {
				editor := tx.t.sequenceEditors[i]
				if editor.def().addr == t.def.addr {
					block = editor.sequence
					break
				}
			}
			var err error
			out, err = t.allocateSequence(ctx, block, want, given != nil)
			return err
		})
		return out, err
	}
	return t.allocateSequence(ctx, nil, want, given != nil)
}

// An insert editor owns [next, end). Its first allocation reserves one ID, so a
// single-row statement advances the counter exactly once. Longer inserts grow
// their reservations to amortize counter transactions, including explicit IDs.
type sequenceBlock struct {
	next, end, size uint64
}

func (t *Table) allocateSequence(ctx *sql.Context, block *sequenceBlock, want uint64, explicit bool) (uint64, error) {
	if block != nil {
		if explicit && want < block.end {
			block.next = max(block.next, want+1)
			return want, nil
		}
		if !explicit && block.next < block.end {
			id := block.next
			block.next++
			return id, nil
		}
	}
	size := uint64(1)
	if block != nil {
		size = max(1, min(256, block.size*2))
	}
	var out, end, firstUnused uint64
	err := t.db.store.retry(ctx, func(c *effects.Context) (bool, error) {
		node, next, err := readSequence(c, t.def.addr)
		if err != nil {
			return false, err
		}
		out = next
		if explicit {
			out = want
			if want < next {
				end, firstUnused = next, next // the interval below next belongs to earlier reservations
				return false, nil
			}
		}
		if out == ^uint64(0) {
			end, firstUnused = out, out
			return false, nil
		}
		end = out + min(size, ^uint64(0)-out)
		// Near the column limit, avoid consuming its remaining valid IDs as gaps.
		if end-out > 1 && t.def.autoIncrement >= 0 {
			if _, inRange, err := t.def.schema.Schema[t.def.autoIncrement].Type.Convert(ctx, end-1); err != nil || inRange != sql.InRange {
				end = out + 1
			}
		}
		firstUnused = out + 1
		return true, writeSequence(c, node, end)
	})
	if err == nil && block != nil {
		block.next, block.end, block.size = firstUnused, end, size
	}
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
