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
	"slices"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// Column changes. A column keeps its ID while its stored representation stays the same: renaming it, moving it or
// changing its default rewrites nothing. A change of type gives it a new ID, rewrites its values, and refills every
// access path whose keys it is part of. GMS fills a new column's default into existing rows itself, through Update.

var _ sql.AlterableTable = (*Table)(nil)

// position returns where a column goes in a list of n columns.
func position(def *tableDef, order *sql.ColumnOrder, n int) (int, error) {
	if order == nil {
		return n, nil
	}
	if order.First {
		return 0, nil
	}
	o := def.schema.Schema.IndexOfColName(order.AfterColumn)
	if o < 0 {
		return 0, sql.ErrTableColumnNotFound.New(def.name, order.AfterColumn)
	}
	return o + 1, nil
}

// AddColumn implements sql.AlterableTable.
func (t *Table) AddColumn(ctx *sql.Context, col *sql.Column, order *sql.ColumnOrder) error {
	if col.PrimaryKey {
		return fmt.Errorf("adding a primary key column is not supported yet")
	}
	return t.alter(ctx, func(rec *catalog.Table, cur *tableDef) error {
		if cur.schema.Schema.IndexOfColName(col.Name) >= 0 {
			return sql.ErrColumnExists.New(col.Name)
		}
		at, err := position(cur, order, len(cur.columnIDs))
		if err != nil {
			return err
		}
		n := rec.NextColumn()
		rec.SetNextColumn(n + 1)
		id := columnID(n)
		encodeColumn(bindColumn(rec, id), col, rec.Version()+1)
		rec.Columns().Replace(slices.Insert(slices.Clone(cur.columnIDs), at, id)...)
		return nil
	})
}

// DropColumn implements sql.AlterableTable. The column leaves the indexes that name it; an index left with no
// columns is dropped, and the others are refilled. Its values stay in the rows, unread.
func (t *Table) DropColumn(ctx *sql.Context, name string) error {
	var refill []string
	err := t.alter(ctx, func(rec *catalog.Table, cur *tableDef) error {
		o := cur.schema.Schema.IndexOfColName(name)
		if o < 0 {
			return sql.ErrTableColumnNotFound.New(cur.name, name)
		}
		if cur.schema.Schema[o].PrimaryKey {
			return fmt.Errorf("dropping a primary key column is not supported yet")
		}
		id := cur.columnIDs[o]
		if err := removeID(rec.Columns(), id); err != nil {
			return err
		}
		for _, ix := range cur.indexes {
			k := slices.Index(ix.ordinals, o)
			if k < 0 {
				continue
			}
			sub := graphBind(rec, indexSub(ix.id), catalog.IndexType)
			cols := slices.Delete(sub.Columns().Values(), k, k+1)
			if len(cols) == 0 {
				if err := removeID(rec.Indexes(), ix.id); err != nil {
					return err
				}
				continue
			}
			sub.Columns().Replace(cols...)
			if p := sub.Prefixes().Values(); k < len(p) {
				sub.Prefixes().Replace(slices.Delete(p, k, k+1)...)
			}
			if ix.kind == indexKindBTree {
				refill = append(refill, ix.id)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return t.refill(ctx, false, refill, t.def.keyless())
}

// ModifyColumn implements sql.AlterableTable.
func (t *Table) ModifyColumn(ctx *sql.Context, name string, col *sql.Column, order *sql.ColumnOrder) error {
	var oldID, newID string
	var refill []string
	var primary bool
	old := t.def
	err := t.alter(ctx, func(rec *catalog.Table, cur *tableDef) error {
		old = cur
		o := cur.schema.Schema.IndexOfColName(name)
		if o < 0 {
			return sql.ErrTableColumnNotFound.New(cur.name, name)
		}
		if !strings.EqualFold(name, col.Name) && cur.schema.Schema.IndexOfColName(col.Name) >= 0 {
			return sql.ErrColumnExists.New(col.Name)
		}
		oldID = cur.columnIDs[o]
		id := oldID
		since := bindColumn(rec, oldID).Since()
		if cur.schema.Schema[o].Type.String() != col.Type.String() {
			n := rec.NextColumn()
			rec.SetNextColumn(n + 1)
			id = columnID(n)
			newID = id
			since = rec.Version() + 1
		}
		encodeColumn(bindColumn(rec, id), col, since)

		ids := slices.Clone(cur.columnIDs)
		ids[o] = id
		if order != nil {
			ids = slices.Delete(ids, o, o+1)
			at := 0
			if !order.First {
				after := cur.schema.Schema.IndexOfColName(order.AfterColumn)
				if after < 0 {
					return sql.ErrTableColumnNotFound.New(cur.name, order.AfterColumn)
				}
				at = slices.Index(ids, cur.columnIDs[after]) + 1
			}
			ids = slices.Insert(ids, at, id)
		}
		rec.Columns().Replace(ids...)
		if id == oldID {
			return nil
		}
		if pk := rec.PrimaryKey().Values(); slices.Contains(pk, oldID) {
			pk[slices.Index(pk, oldID)] = id
			rec.PrimaryKey().Replace(pk...)
			primary = true
		}
		for _, ix := range cur.indexes {
			if !slices.Contains(ix.ordinals, o) {
				continue
			}
			sub := graphBind(rec, indexSub(ix.id), catalog.IndexType)
			cols := sub.Columns().Values()
			cols[slices.Index(cols, oldID)] = id
			sub.Columns().Replace(cols...)
			if ix.kind == indexKindBTree {
				refill = append(refill, ix.id)
			}
		}
		return nil
	})
	if err != nil || newID == "" {
		return err
	}
	if err := t.rewriteColumn(ctx, old, oldID, newID); err != nil {
		return err
	}
	return t.refill(ctx, primary, refill, t.def.keyless())
}

// rewriteColumn converts every row's value of a column to its new type, stored under its new ID.
func (t *Table) rewriteColumn(ctx *sql.Context, old *tableDef, oldID, newID string) error {
	def := t.def
	o := slices.Index(def.columnIDs, newID)
	typ := def.schema.Schema[o].Type
	from := old.schema.Schema[slices.Index(old.columnIDs, oldID)].Type
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		entries, err := v2.Open(primaryAddress(def.addr)).Scan(c, nil, nil, 0)
		if err != nil {
			return err
		}
		for _, e := range entries {
			node, err := newGraph().GetNode(string(e.Value), c, graph.CompositeType)
			if err != nil {
				return err
			}
			value := node.Value()
			stored := value.Field(oldID)
			if stored == nil {
				continue
			}
			v, err := decodeValue(ctx, from, stored)
			if err != nil {
				return err
			}
			conv, inRange, err := typ.Convert(ctx, v)
			if err != nil {
				return err
			}
			if inRange != sql.InRange {
				return sql.ErrValueOutOfRange.New(v, typ)
			}
			d, err := encodeValue(ctx, typ, conv)
			if err != nil {
				return err
			}
			value.ApplyField(newID, d)
			value.ApplyField(oldID, &pb.DataEffect{Op: pb.EffectOp_REMOVE_OP})
			if err := emitNode(c, newGraph(), node, updateKind); err != nil {
				return err
			}
		}
		return nil
	})
}

// refill recomputes the keys of the given access paths for every row: the primary key (when primary), the indexes
// named, and a keyless table's content index (when content).
func (t *Table) refill(ctx *sql.Context, primary bool, indexes []string, content bool) error {
	if !primary && len(indexes) == 0 && !content {
		return nil
	}
	def := t.def
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		clear := func(addr string) (*v2.Tree, error) {
			tree := v2.Open(addr)
			entries, err := tree.Scan(c, nil, nil, 0)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				if _, err := tree.Delete(c, e.Key); err != nil {
					return nil, err
				}
			}
			return tree, nil
		}
		rows, err := v2.Open(primaryAddress(def.addr)).Scan(c, nil, nil, 0)
		if err != nil {
			return err
		}
		var pk, ct *v2.Tree
		if primary {
			if pk, err = clear(primaryAddress(def.addr)); err != nil {
				return err
			}
		}
		if content {
			if ct, err = clear(contentAddress(def.addr)); err != nil {
				return err
			}
		}
		trees := make(map[string]*v2.Tree)
		for _, id := range indexes {
			if trees[id], err = clear(indexAddress(def.addr, id)); err != nil {
				return err
			}
		}
		for _, e := range rows {
			addr := string(e.Value)
			row, _, found, err := readRow(ctx, c, tx.policy, tagRowScan, def, addr)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			rowID, err := rowIDOf(def, addr)
			if err != nil {
				return err
			}
			if pk != nil {
				key, err := primaryKey(ctx, def, row, rowID)
				if err != nil {
					return err
				}
				if err := putUnique(ctx, c, tx, def, pk, key, addr, row, def.schema.PkOrdinals, true); err != nil {
					return err
				}
			}
			if ct != nil {
				key, err := contentKey(ctx, def, row, rowID)
				if err != nil {
					return err
				}
				if err := ct.Put(c, key, []byte(addr)); err != nil {
					return err
				}
			}
			for _, ix := range def.indexes {
				tree := trees[ix.id]
				if tree == nil {
					continue
				}
				key, unique, err := indexKey(ctx, def, ix, row, rowID)
				if err != nil {
					return err
				}
				if !unique {
					if err := tree.Put(c, key, []byte(addr)); err != nil {
						return err
					}
					continue
				}
				if err := putUnique(ctx, c, tx, def, tree, key, addr, row, ix.ordinals, false); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// putUnique adds a unique key, failing if another row holds it.
func putUnique(ctx *sql.Context, c *effects.Context, tx *txn, def *tableDef, tree *v2.Tree, key []byte, addr string, row sql.Row, ordinals []int, isPK bool) error {
	other, found, err := tree.Get(c, key)
	if err != nil {
		return err
	}
	if found && string(other) != addr {
		existing, _, _, err := readRow(ctx, c, tx.policy, tagUniqueCheck, def, string(other))
		if err != nil {
			return err
		}
		return sql.NewUniqueKeyErr(formatKey(row, ordinals), isPK, existing)
	}
	return tree.Put(c, key, []byte(addr))
}
