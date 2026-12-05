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
	"fmt"
	"io"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"
)

// Table is one SQL table, at the definition its transaction read.
type Table struct {
	db  *Database
	def *tableDef
}

var (
	_ sql.Table             = (*Table)(nil)
	_ sql.PrimaryKeyTable   = (*Table)(nil)
	_ sql.CommentedTable    = (*Table)(nil)
	_ sql.InsertableTable   = (*Table)(nil)
	_ sql.UpdatableTable    = (*Table)(nil)
	_ sql.DeletableTable    = (*Table)(nil)
	_ sql.ReplaceableTable  = (*Table)(nil)
	_ sql.TruncateableTable = (*Table)(nil)
)

func (t *Table) Name() string                                       { return t.def.name }
func (t *Table) String() string                                     { return t.def.name }
func (t *Table) Schema(*sql.Context) sql.Schema                     { return t.def.schema.Schema }
func (t *Table) Collation() sql.CollationID                         { return t.def.collation }
func (t *Table) Comment() string                                    { return t.def.comment }
func (t *Table) PrimaryKeySchema(*sql.Context) sql.PrimaryKeySchema { return t.def.schema }

type singlePartition struct{}

func (singlePartition) Key() []byte { return []byte("all") }

// Partitions implements sql.Table. A table is one partition, read in primary-key order.
func (t *Table) Partitions(*sql.Context) (sql.PartitionIter, error) {
	return sql.PartitionsToPartitionIter(singlePartition{}), nil
}

// PartitionRows implements sql.Table. The scan reads the whole primary interval before returning, so the rows it
// visits are those that existed when the statement's scan began, whatever the statement writes while it runs.
func (t *Table) PartitionRows(ctx *sql.Context, p sql.Partition) (sql.RowIter, error) {
	if lp, ok := p.(lookupPartition); ok {
		return t.lookupRows(ctx, lp.lookup)
	}
	var entries []v2.Entry
	err := t.db.store.inTxn(ctx, false, func(tx *txn, c *effects.Context) error {
		var err error
		entries, err = v2.Open(primaryAddress(t.def.addr)).Scan(c, nil, nil, 0)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &rowIter{table: t, entries: entries, tag: tagRowScan}, nil
}

// rowIter reads the rows that index entries point to.
type rowIter struct {
	table   *Table
	entries []v2.Entry
	tag     string
	i       int
}

func (it *rowIter) Next(ctx *sql.Context) (sql.Row, error) {
	for it.i < len(it.entries) {
		addr := string(it.entries[it.i].Value)
		it.i++
		var row sql.Row
		var found bool
		err := it.table.db.store.inTxn(ctx, false, func(tx *txn, c *effects.Context) error {
			var err error
			row, _, found, err = readRow(ctx, c, tx.policy, it.tag, it.table.def, addr)
			return err
		})
		if err != nil {
			return nil, err
		}
		if found {
			return row, nil
		}
	}
	return nil, io.EOF
}

func (it *rowIter) Close(*sql.Context) error { return nil }

// Rows. A row is a graph node whose value has one keyed entry per stored column ID, plus the version of the table
// definition it was written under.

const rowVersionField = "~v"

// readRow reads the row at addr. A row an index points to can be missing only if the index is corrupt.
func readRow(ctx *sql.Context, c *effects.Context, policy IsolationPolicy, tag string, def *tableDef, addr string) (sql.Row, *graph.Node[*graph.Composite], bool, error) {
	g := newGraph()
	node, err := g.GetNode(addr, c, graph.CompositeType)
	if err != nil {
		return nil, nil, false, err
	}
	if err := observe(c, policy, tag, addr); err != nil {
		return nil, nil, false, err
	}
	value := node.Value()
	if value.Field(rowVersionField) == nil {
		return nil, nil, false, nil
	}
	row, err := decodeRow(ctx, def, value)
	return row, node, true, err
}

func decodeRow(ctx *sql.Context, def *tableDef, value *graph.Composite) (sql.Row, error) {
	row := make(sql.Row, len(def.columnIDs))
	for i, id := range def.columnIDs {
		col := def.schema.Schema[i]
		if col.Virtual {
			continue
		}
		d := value.Field(id)
		if d == nil {
			continue
		}
		v, err := decodeValue(ctx, col.Type, d)
		if err != nil {
			return nil, fmt.Errorf("table %s column %s: %w", def.name, col.Name, err)
		}
		row[i] = v
	}
	return row, nil
}

// encodeRowFields writes row's values into a row value. Only columns whose value differs from old are written; old
// is nil for a new row.
func encodeRowFields(ctx *sql.Context, def *tableDef, value *graph.Composite, old, row sql.Row) error {
	for i, id := range def.columnIDs {
		col := def.schema.Schema[i]
		if col.Virtual {
			continue
		}
		if old != nil {
			same, err := sameValue(ctx, col.Type, old[i], row[i])
			if err != nil {
				return err
			}
			if same {
				continue
			}
		}
		if row[i] == nil {
			if old != nil {
				value.ApplyField(id, &pb.DataEffect{Op: pb.EffectOp_REMOVE_OP})
			}
			continue
		}
		d, err := encodeValue(ctx, col.Type, row[i])
		if err != nil {
			return fmt.Errorf("table %s column %s: %w", def.name, col.Name, err)
		}
		value.ApplyField(id, d)
	}
	value.ApplyField(rowVersionField, &pb.DataEffect{Op: pb.EffectOp_INSERT_OP, Merge: pb.MergeRule_LAST_WRITE_WINS, Value: &pb.DataEffect_IntVal{IntVal: def.version}})
	return nil
}

// sameValue reports whether a and b are stored identically. Values that compare equal can still differ (trailing
// spaces, letter case), and those differences are stored.
func sameValue(ctx *sql.Context, t sql.Type, a, b any) (bool, error) {
	if a == nil || b == nil {
		return a == nil && b == nil, nil
	}
	ea, err := encodeValue(ctx, t, a)
	if err != nil {
		return false, err
	}
	eb, err := encodeValue(ctx, t, b)
	if err != nil {
		return false, err
	}
	return ea.GetIntVal() == eb.GetIntVal() && ea.GetFloatVal() == eb.GetFloatVal() && string(ea.GetRaw()) == string(eb.GetRaw()), nil
}

// Inserter implements sql.InsertableTable.
func (t *Table) Inserter(ctx *sql.Context) sql.RowInserter { return t.editor(ctx) }

// Updater implements sql.UpdatableTable.
func (t *Table) Updater(ctx *sql.Context) sql.RowUpdater { return t.editor(ctx) }

// Deleter implements sql.DeletableTable.
func (t *Table) Deleter(ctx *sql.Context) sql.RowDeleter { return t.editor(ctx) }

// Replacer implements sql.ReplaceableTable.
func (t *Table) Replacer(ctx *sql.Context) sql.RowReplacer { return t.editor(ctx) }

// Truncate implements sql.TruncateableTable. It runs in the caller's transaction: GMS turns an unfiltered DELETE into
// a truncate, which must roll back with the transaction.
func (t *Table) Truncate(ctx *sql.Context) (int, error) {
	e := t.editor(ctx)
	n := 0
	err := t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		entries, err := v2.Open(primaryAddress(t.def.addr)).Scan(c, nil, nil, 0)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			row, node, found, err := readRow(ctx, c, tx.policy, tagRowWrite, t.def, string(entry.Value))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if err := e.deleteRow(ctx, c, tx, row, entry.Key, node); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

func formatKey(row sql.Row, ordinals []int) string {
	parts := make([]string, len(ordinals))
	for i, o := range ordinals {
		parts[i] = fmt.Sprint(row[o])
	}
	return "[" + strings.Join(parts, ",") + "]"
}

var _ sql.StatisticsTable = (*Table)(nil)

// RowCount implements sql.StatisticsTable. GMS asks for it while planning every statement, where it is not a semantic
// read, and the engine cannot read without observing what it read (B3 in the design): counting here would make every
// statement conflict with every writer of the tables it plans over. So no count is known. GMS's MATCH ... AGAINST
// also uses it, for relevance, which is therefore wrong until a count can be read for planning without observing it.
func (t *Table) RowCount(*sql.Context) (uint64, bool, error) { return 0, false, nil }

// DataLength implements sql.StatisticsTable.
func (t *Table) DataLength(*sql.Context) (uint64, error) { return 0, nil }
