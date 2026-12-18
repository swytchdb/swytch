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
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"
)

// editor writes a table's rows and index entries in the statement's transaction.
type editor struct {
	table *Table
	// statements are the savepoints of the statements this editor is part of, innermost last. GMS completes IGNORE
	// statements row by row, and nests trigger statements, so statements can begin again before the editor closes.
	statements    []transactionSavepoint
	sequence      *sequenceBlock
	sequenceOwner *txn
}

var _ sql.TableEditor = (*editor)(nil)

func (t *Table) editor(*sql.Context) *editor { return &editor{table: t} }

func (e *editor) store() *Store  { return e.table.db.store }
func (e *editor) def() *tableDef { return e.table.def }

// StatementBegin implements sql.EditOpenerCloser. Restoring the savepoint undoes everything written after it in the
// transaction, including writes of other editors of the same statement (triggers, cascades).
func (e *editor) StatementBegin(ctx *sql.Context) {
	_ = e.store().inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		if e.sequence != nil && e.sequenceOwner == nil {
			e.sequenceOwner = t
			t.sequenceEditors = append(t.sequenceEditors, e)
		}
		e.statements = append(e.statements, t.savepoint())
		return nil
	})
}

// DiscardChanges implements sql.EditOpenerCloser.
func (e *editor) DiscardChanges(ctx *sql.Context, _ error) error {
	if len(e.statements) == 0 {
		return nil
	}
	sp := e.statements[len(e.statements)-1]
	e.statements = e.statements[:len(e.statements)-1]
	return e.store().inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		t.restore(sp)
		return nil
	})
}

// StatementComplete implements sql.EditOpenerCloser.
func (e *editor) StatementComplete(*sql.Context) error {
	if len(e.statements) > 0 {
		e.statements = e.statements[:len(e.statements)-1]
	}
	return nil
}

// Close implements sql.Closer. Writes are already part of the transaction.
func (e *editor) Close(*sql.Context) error {
	if t := e.sequenceOwner; t != nil {
		t.mu.Lock()
		t.sequenceEditors = slices.DeleteFunc(t.sequenceEditors, func(active *editor) bool { return active == e })
		e.sequenceOwner = nil
		t.mu.Unlock()
	}
	return nil
}

func (t *Table) insertEditor(ctx *sql.Context) *editor {
	e := t.editor(ctx)
	if t.def.autoIncrement >= 0 {
		e.sequence = &sequenceBlock{}
	}
	return e
}

// Insert implements sql.RowInserter.
func (e *editor) Insert(ctx *sql.Context, row sql.Row) error {
	return e.store().inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		if err := observe(c, t.policy, tagTableSchemaWrite, e.def().addr); err != nil {
			return err
		}
		return e.insertRow(ctx, c, t, row)
	})
}

func (e *editor) insertRow(ctx *sql.Context, c *effects.Context, t *txn, row sql.Row) error {
	def := e.def()
	rowID := e.store().rowIDs.next()
	key, err := primaryKey(ctx, def, row, rowID)
	if err != nil {
		return err
	}
	primary := v2.Open(primaryAddress(def.addr))
	if !def.keyless() {
		if existing, found, err := e.lookup(ctx, c, t, primary, key); err != nil {
			return err
		} else if found {
			return sql.NewUniqueKeyErr(formatKey(row, def.schema.PkOrdinals), true, existing)
		}
	}
	keys := make([][]byte, len(def.indexes))
	for i, ix := range def.indexes {
		if ix.kind != indexKindBTree {
			continue
		}
		k, unique, err := indexKey(ctx, def, ix, row, rowID)
		if err != nil {
			return err
		}
		keys[i] = k
		if unique {
			if existing, found, err := e.lookup(ctx, c, t, v2.Open(indexAddress(def.addr, ix.id)), k); err != nil {
				return err
			} else if found {
				return sql.NewUniqueKeyErr(formatKey(row, ix.ordinals), false, existing)
			}
		}
	}

	addr := rowAddress(def.addr, rowID)
	value := graph.NewComposite()
	if err := encodeRowFields(ctx, def, value, nil, row); err != nil {
		return err
	}
	g := newGraph()
	g.CreateNode(addr, value)
	if err := emitNodes(c, g, writesOf(addr, insertKind)); err != nil {
		return err
	}
	if err := primary.Put(c, key, []byte(addr)); err != nil {
		return err
	}
	for i, ix := range def.indexes {
		if keys[i] == nil {
			continue
		}
		if err := v2.Open(indexAddress(def.addr, ix.id)).Put(c, keys[i], []byte(addr)); err != nil {
			return err
		}
	}
	if def.keyless() {
		ck, err := contentKey(ctx, def, row, rowID)
		if err != nil {
			return err
		}
		if err := v2.Open(contentAddress(def.addr)).Put(c, ck, []byte(addr)); err != nil {
			return err
		}
	}
	t.changeRowCount(def.addr, 1)
	return nil
}

// lookup reads the row a unique key points to. When read observations are disabled,
// the subsequent index mutation carries the key predicate for competing inserts.
func (e *editor) lookup(ctx *sql.Context, c *effects.Context, t *txn, tree *v2.Tree, key []byte) (sql.Row, bool, error) {
	addr, found, err := tree.Get(c, key)
	if err != nil || !found {
		return nil, false, err
	}
	row, _, ok, err := readRow(ctx, c, t.policy, tagUniqueCheck, e.def(), string(addr))
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, fmt.Errorf("table %s: index entry points to a missing row", e.def().name)
	}
	return row, true, nil
}

// Update implements sql.RowUpdater.
func (e *editor) Update(ctx *sql.Context, old, row sql.Row) error {
	return e.store().inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		if err := observe(c, t.policy, tagTableSchemaWrite, e.def().addr); err != nil {
			return err
		}
		def := e.def()
		oldKey, node, stored, err := e.locate(ctx, c, t, old)
		if err != nil {
			return err
		}
		addr := string(node.Address())
		rowID, err := rowIDOf(def, addr)
		if err != nil {
			return err
		}

		newKey, err := primaryKey(ctx, def, row, rowID)
		if err != nil {
			return err
		}
		primary := v2.Open(primaryAddress(def.addr))
		if !bytes.Equal(oldKey, newKey) {
			if existing, found, err := e.lookup(ctx, c, t, primary, newKey); err != nil {
				return err
			} else if found {
				return sql.NewUniqueKeyErr(formatKey(row, def.schema.PkOrdinals), true, existing)
			}
		}
		type change struct{ old, new []byte }
		changes := make([]*change, len(def.indexes))
		for i, ix := range def.indexes {
			if ix.kind != indexKindBTree {
				continue
			}
			ok, _, err := indexKey(ctx, def, ix, stored, rowID)
			if err != nil {
				return err
			}
			nk, unique, err := indexKey(ctx, def, ix, row, rowID)
			if err != nil {
				return err
			}
			if bytes.Equal(ok, nk) {
				continue
			}
			if unique {
				if existing, found, err := e.lookup(ctx, c, t, v2.Open(indexAddress(def.addr, ix.id)), nk); err != nil {
					return err
				} else if found {
					return sql.NewUniqueKeyErr(formatKey(row, ix.ordinals), false, existing)
				}
			}
			changes[i] = &change{old: ok, new: nk}
		}

		if err := encodeRowFields(ctx, def, node.Value(), stored, row); err != nil {
			return err
		}
		g := newGraph()
		if err := emitNode(c, g, node, updateKind); err != nil {
			return err
		}
		if !bytes.Equal(oldKey, newKey) {
			if err := deleteIndexEntry(c, primary, oldKey, def.name, primaryIndexName); err != nil {
				return err
			}
			if err := primary.Put(c, newKey, []byte(addr)); err != nil {
				return err
			}
		}
		for i, ch := range changes {
			if ch == nil {
				continue
			}
			tree := v2.Open(indexAddress(def.addr, def.indexes[i].id))
			if err := deleteIndexEntry(c, tree, ch.old, def.name, def.indexes[i].name); err != nil {
				return err
			}
			if err := tree.Put(c, ch.new, []byte(addr)); err != nil {
				return err
			}
		}
		if def.keyless() {
			content := v2.Open(contentAddress(def.addr))
			oc, err := contentKey(ctx, def, stored, rowID)
			if err != nil {
				return err
			}
			nc, err := contentKey(ctx, def, row, rowID)
			if err != nil {
				return err
			}
			if !bytes.Equal(oc, nc) {
				if err := deleteIndexEntry(c, content, oc, def.name, "content"); err != nil {
					return err
				}
				if err := content.Put(c, nc, []byte(addr)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// emitNode publishes the pending edits of a node read through another graph handle.
func emitNode(c *effects.Context, g *graph.Graph, node *graph.Node[*graph.Composite], kind pbRowWriteKind) error {
	if err := node.EmitGraphNode(c); err != nil {
		return err
	}
	return describeWrite(c, string(node.Address()), kind)
}

// Delete implements sql.RowDeleter.
func (e *editor) Delete(ctx *sql.Context, row sql.Row) error {
	return e.store().inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		if err := observe(c, t.policy, tagTableSchemaWrite, e.def().addr); err != nil {
			return err
		}
		key, node, stored, err := e.locate(ctx, c, t, row)
		if err != nil {
			return err
		}
		return e.deleteRow(ctx, c, t, stored, key, node)
	})
}

func (e *editor) deleteRow(ctx *sql.Context, c *effects.Context, t *txn, stored sql.Row, key []byte, node *graph.Node[*graph.Composite]) error {
	def := e.def()
	addr := string(node.Address())
	rowID, err := rowIDOf(def, addr)
	if err != nil {
		return err
	}
	node.Delete()
	if err := emitNode(c, newGraph(), node, deleteKind); err != nil {
		return err
	}
	if err := deleteIndexEntry(c, v2.Open(primaryAddress(def.addr)), key, def.name, primaryIndexName); err != nil {
		return err
	}
	for _, ix := range def.indexes {
		if ix.kind != indexKindBTree {
			continue
		}
		k, _, err := indexKey(ctx, def, ix, stored, rowID)
		if err != nil {
			return err
		}
		if err := deleteIndexEntry(c, v2.Open(indexAddress(def.addr, ix.id)), k, def.name, ix.name); err != nil {
			return err
		}
	}
	if def.keyless() {
		ck, err := contentKey(ctx, def, stored, rowID)
		if err != nil {
			return err
		}
		if err := deleteIndexEntry(c, v2.Open(contentAddress(def.addr)), ck, def.name, "content"); err != nil {
			return err
		}
	}
	t.changeRowCount(def.addr, -1)
	return nil
}

// locate finds the stored row that GMS names by value: through the primary key, or for a keyless table through the
// content index, taking the first stored row equal to it.
func (e *editor) locate(ctx *sql.Context, c *effects.Context, t *txn, row sql.Row) ([]byte, *graph.Node[*graph.Composite], sql.Row, error) {
	def := e.def()
	if !def.keyless() {
		key, err := primaryKey(ctx, def, row, nil)
		if err != nil {
			return nil, nil, nil, err
		}
		addr, found, err := v2.Open(primaryAddress(def.addr)).Get(c, key)
		if err != nil {
			return nil, nil, nil, err
		}
		if !found {
			return nil, nil, nil, sql.ErrDeleteRowNotFound.New()
		}
		stored, node, ok, err := readRow(ctx, c, t.policy, tagRowWrite, def, string(addr))
		if err != nil {
			return nil, nil, nil, err
		}
		if !ok {
			return nil, nil, nil, fmt.Errorf("table %s: index entry points to a missing row", def.name)
		}
		return key, node, stored, nil
	}
	prefix, err := contentHash(ctx, def, row)
	if err != nil {
		return nil, nil, nil, err
	}
	entries, err := v2.Open(contentAddress(def.addr)).Scan(c, prefix, prefixEnd(prefix), 0)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, entry := range entries {
		stored, node, ok, err := readRow(ctx, c, t.policy, tagRowLocate, def, string(entry.Value))
		if err != nil {
			return nil, nil, nil, err
		}
		if !ok {
			continue
		}
		equal, err := rowsEqual(ctx, def.schema.Schema, stored, row)
		if err != nil {
			return nil, nil, nil, err
		}
		if equal {
			id, err := rowIDOf(def, string(entry.Value))
			return id, node, stored, err
		}
	}
	return nil, nil, nil, sql.ErrDeleteRowNotFound.New()
}

func rowsEqual(ctx *sql.Context, schema sql.Schema, a, b sql.Row) (bool, error) {
	for i, col := range schema {
		if col.Virtual {
			continue
		}
		same, err := sameValue(ctx, col.Type, a[i], b[i])
		if err != nil || !same {
			return false, err
		}
	}
	return true, nil
}

// A located row must have an entry in every applicable index. A silent
// miss would allow the statement to commit with a stale index.
func deleteIndexEntry(c *effects.Context, tree *v2.Tree, key []byte, table, index string) error {
	found, err := tree.Delete(c, key)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("table %s: missing entry in index %s", table, index)
	}
	return nil
}

// primaryKey returns a row's key in the primary access path: its encoded primary key, or its row identity for a
// keyless table.
func primaryKey(ctx *sql.Context, def *tableDef, row sql.Row, rowID []byte) ([]byte, error) {
	if def.keyless() {
		return rowID, nil
	}
	var key []byte
	for i, o := range def.schema.PkOrdinals {
		var prefix int64
		if i < len(def.pkPrefixes) {
			prefix = def.pkPrefixes[i]
		}
		var err error
		key, err = appendKey(ctx, key, def.schema.Schema[o].Type, truncate(def.schema.Schema[o].Type, row[o], prefix))
		if err != nil {
			return nil, err
		}
	}
	return key, nil
}

// indexKey returns a row's key in a secondary index, and whether that key enforces uniqueness. A non-unique index's
// key, and a unique index's key with a NULL part (NULLs never conflict), end with the row identity.
func indexKey(ctx *sql.Context, def *tableDef, ix *indexDef, row sql.Row, rowID []byte) ([]byte, bool, error) {
	var key []byte
	hasNull := false
	for i, o := range ix.ordinals {
		var prefix int64
		if i < len(ix.prefixes) {
			prefix = ix.prefixes[i]
		}
		if row[o] == nil {
			hasNull = true
		}
		var err error
		key, err = appendKey(ctx, key, def.schema.Schema[o].Type, truncate(def.schema.Schema[o].Type, row[o], prefix))
		if err != nil {
			return nil, false, err
		}
	}
	unique := ix.unique && !hasNull
	if !unique {
		key = append(key, rowID...)
	}
	return key, unique, nil
}

// truncate applies an index prefix length: characters for character types, bytes for binary types.
func truncate(t sql.Type, v any, prefix int64) any {
	if prefix <= 0 || v == nil {
		return v
	}
	switch s := v.(type) {
	case string:
		if types.IsBinaryType(t) {
			if int64(len(s)) > prefix {
				return s[:prefix]
			}
			return s
		}
		if int64(utf8.RuneCountInString(s)) <= prefix {
			return s
		}
		n := 0
		for i := range s {
			if int64(n) == prefix {
				return s[:i]
			}
			n++
		}
		return s
	case []byte:
		if int64(len(s)) > prefix {
			return s[:prefix]
		}
	}
	return v
}

// contentHash is the leading part of a keyless row's content-index key: a hash of its non-NULL stored values, each
// with its column's identity. A column that is NULL in every row (one just added) leaves every hash unchanged.
func contentHash(ctx *sql.Context, def *tableDef, row sql.Row) ([]byte, error) {
	h := sha256.New()
	for i, col := range def.schema.Schema {
		if col.Virtual || row[i] == nil {
			continue
		}
		d, err := encodeValue(ctx, col.Type, row[i])
		if err != nil {
			return nil, err
		}
		var n [8]byte
		h.Write([]byte(def.columnIDs[i]))
		h.Write([]byte{0})
		binary.BigEndian.PutUint64(n[:], uint64(d.GetIntVal())^math.Float64bits(d.GetFloatVal()))
		h.Write(n[:])
		binary.BigEndian.PutUint64(n[:], uint64(len(d.GetRaw())))
		h.Write(n[:])
		h.Write(d.GetRaw())
	}
	return h.Sum(nil), nil
}

func contentKey(ctx *sql.Context, def *tableDef, row sql.Row, rowID []byte) ([]byte, error) {
	h, err := contentHash(ctx, def, row)
	if err != nil {
		return nil, err
	}
	return append(h, rowID...), nil
}

// prefixEnd returns the least key greater than every key with prefix p.
func prefixEnd(p []byte) []byte {
	end := bytes.Clone(p)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xFF {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
