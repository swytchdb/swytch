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
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/shopspring/decimal"
	"github.com/swytchdb/engine/effects"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

const primaryIndexName = "PRIMARY"

// Index is a table's primary access path or one of its secondary indexes. Keys are order-preserving encodings of the
// indexed values, so a range of values is an interval of keys.
type Index struct {
	table *Table
	// def is nil for the primary key.
	def *indexDef
}

var (
	_ sql.Index         = (*Index)(nil)
	_ sql.OrderedIndex  = (*Index)(nil)
	_ sql.ExtendedIndex = (*Index)(nil)
)

func (ix *Index) primary() bool { return ix.def == nil }

func (ix *Index) ordinals() []int {
	if ix.primary() {
		return ix.table.def.schema.PkOrdinals
	}
	return ix.def.ordinals
}

func (ix *Index) prefixes() []int64 {
	if ix.primary() {
		return ix.table.def.pkPrefixes
	}
	return ix.def.prefixes
}

func (ix *Index) address() string {
	if ix.primary() {
		return primaryAddress(ix.table.def.addr)
	}
	return indexAddress(ix.table.def.addr, ix.def.id)
}

func (ix *Index) ID() string {
	if ix.primary() {
		return primaryIndexName
	}
	return ix.def.name
}

func (ix *Index) Database() string { return ix.table.db.Name() }
func (ix *Index) Table() string    { return ix.table.def.name }

func (ix *Index) expression(o int) string {
	return ix.table.def.name + "." + ix.table.def.schema.Schema[o].Name
}

func (ix *Index) Expressions() []string {
	out := make([]string, 0, len(ix.ordinals()))
	for _, o := range ix.ordinals() {
		out = append(out, ix.expression(o))
	}
	return out
}

// extendedOrdinals are the indexed columns followed by the primary key columns the index doesn't name.
func (ix *Index) extendedOrdinals() []int {
	out := slices.Clone(ix.ordinals())
	for _, o := range ix.table.def.schema.PkOrdinals {
		if !slices.Contains(out, o) {
			out = append(out, o)
		}
	}
	return out
}

func (ix *Index) ExtendedExpressions(*sql.Context) []string {
	var out []string
	for _, o := range ix.extendedOrdinals() {
		out = append(out, ix.expression(o))
	}
	return out
}

func (ix *Index) ColumnExpressionTypes(*sql.Context) []sql.ColumnExpressionType {
	var out []sql.ColumnExpressionType
	for _, o := range ix.ordinals() {
		out = append(out, sql.ColumnExpressionType{Expression: ix.expression(o), Type: ix.table.def.schema.Schema[o].Type})
	}
	return out
}

func (ix *Index) ExtendedColumnExpressionTypes(*sql.Context) []sql.ColumnExpressionType {
	var out []sql.ColumnExpressionType
	for _, o := range ix.extendedOrdinals() {
		out = append(out, sql.ColumnExpressionType{Expression: ix.expression(o), Type: ix.table.def.schema.Schema[o].Type})
	}
	return out
}

func (ix *Index) IsUnique() bool                             { return ix.primary() || ix.def.unique }
func (ix *Index) IsSpatial() bool                            { return !ix.primary() && ix.def.kind == indexKindSpatial }
func (ix *Index) IsFullText() bool                           { return !ix.primary() && ix.def.kind == indexKindFulltext }
func (ix *Index) IsVector() bool                             { return !ix.primary() && ix.def.kind == indexKindVector }
func (ix *Index) IsGenerated() bool                          { return false }
func (ix *Index) IndexType() string                          { return "BTREE" }
func (ix *Index) CanSupport(*sql.Context, ...sql.Range) bool { return ix.kind() == indexKindBTree }
func (ix *Index) CanSupportOrderBy(sql.Expression) bool      { return false }
func (ix *Index) Order(*sql.Context) sql.IndexOrder          { return sql.IndexOrderAsc }
func (ix *Index) Reversible(*sql.Context) bool               { return true }

func (ix *Index) kind() uint8 {
	if ix.primary() {
		return indexKindBTree
	}
	return ix.def.kind
}

func (ix *Index) Comment() string {
	if ix.primary() {
		return ""
	}
	return ix.def.comment
}

func (ix *Index) PrefixLengths() []uint16 {
	p := ix.prefixes()
	if !slices.ContainsFunc(p, func(n int64) bool { return n > 0 }) {
		return nil
	}
	out := make([]uint16, len(p))
	for i, n := range p {
		out[i] = uint16(n)
	}
	return out
}

func (ix *Index) CoversColumns(cols []string) bool {
	for _, col := range cols {
		if !slices.ContainsFunc(ix.ordinals(), func(o int) bool {
			return strings.EqualFold(ix.table.def.schema.Schema[o].Name, col)
		}) {
			return false
		}
	}
	return true
}

// GetIndexes implements sql.IndexAddressable.
func (t *Table) GetIndexes(*sql.Context) ([]sql.Index, error) {
	var out []sql.Index
	if !t.def.keyless() {
		out = append(out, &Index{table: t})
	}
	for _, d := range t.def.indexes {
		out = append(out, &Index{table: t, def: d})
	}
	return out, nil
}

// PreciseMatch implements sql.IndexAddressable. A lookup can return rows just outside its ranges (where a bound has
// no exact key), so GMS keeps its filters.
func (t *Table) PreciseMatch() bool { return false }

// IndexedAccess implements sql.IndexAddressable.
func (t *Table) IndexedAccess(_ *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	ix, ok := lookup.Index.(*Index)
	if !ok || ix.kind() != indexKindBTree {
		return nil
	}
	return &indexedTable{Table: t}
}

type indexedTable struct {
	*Table
}

type lookupPartition struct{ lookup sql.IndexLookup }

func (lookupPartition) Key() []byte { return []byte("lookup") }

// LookupPartitions implements sql.IndexedTable.
func (t *indexedTable) LookupPartitions(_ *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	return sql.PartitionsToPartitionIter(lookupPartition{lookup: lookup}), nil
}

// lookupRows reads the rows of an index lookup. Each range is read as one key interval of the index, which the read
// observes: a concurrent write of a key in the interval conflicts with this transaction.
func (t *Table) lookupRows(ctx *sql.Context, lookup sql.IndexLookup) (sql.RowIter, error) {
	ix, ok := lookup.Index.(*Index)
	if !ok {
		return nil, fmt.Errorf("index %s is not an index of table %s", lookup.Index.ID(), t.def.name)
	}
	ranges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
	if !ok {
		return nil, fmt.Errorf("unsupported range collection %T", lookup.Ranges)
	}
	var entries []v2.Entry
	err := t.db.store.inTxn(ctx, false, func(tx *txn, c *effects.Context) error {
		tree := v2.Open(ix.address())
		for _, r := range ranges {
			lower, upper, exact, empty, err := ix.interval(ctx, r)
			if err != nil {
				return err
			}
			if empty {
				continue
			}
			if exact != nil {
				v, found, err := tree.Get(c, exact)
				if err != nil {
					return err
				}
				if found {
					entries = append(entries, v2.Entry{Key: exact, Value: v})
				}
				continue
			}
			found, err := tree.Scan(c, lower, upper, 0)
			if err != nil {
				return err
			}
			entries = append(entries, found...)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if lookup.IsReverse {
		slices.Reverse(entries)
	}
	return &rowIter{table: t, entries: entries, tag: tagRowLookup}, nil
}

// interval returns the key interval [lower, upper) that holds every key in r, or exact when r is one key of a unique
// index. Leading columns that r fixes to one value narrow the interval; the first column that doesn't, bounds it.
func (ix *Index) interval(ctx *sql.Context, r sql.MySQLRange) (lower, upper, exact []byte, empty bool, err error) {
	ordinals := ix.ordinals()
	prefixes := ix.prefixes()
	var key []byte
	for i, ce := range r {
		if i >= len(ordinals) {
			break
		}
		typ := ix.table.def.schema.Schema[ordinals[i]].Type
		var prefix int64
		if i < len(prefixes) {
			prefix = prefixes[i]
		}
		if v, null, point := pointOf(ctx, ce); point {
			if null {
				key = append(key, 0x00)
				continue
			}
			enc, ok, err := boundKey(ctx, typ, v, prefix)
			if err != nil {
				return nil, nil, nil, false, err
			}
			if !ok {
				break
			}
			key = append(key, enc...)
			if prefix > 0 {
				// A prefix fixes only a range of values; later columns are not ordered within it.
				return key, prefixEnd(key), nil, false, nil
			}
			continue
		}
		lower, upper, empty, err = columnInterval(ctx, key, typ, ce, prefix)
		return lower, upper, nil, empty, err
	}
	if len(r) >= len(ordinals) && ix.IsUnique() && !slices.ContainsFunc(prefixes, func(n int64) bool { return n > 0 }) && !containsNullKey(r) {
		return nil, nil, key, false, nil
	}
	return key, prefixEnd(key), nil, false, nil
}

func containsNullKey(r sql.MySQLRange) bool {
	for _, ce := range r {
		if _, ok := ce.LowerBound.(sql.BelowNull); ok {
			return true
		}
	}
	return false
}

// pointOf reports whether ce is a single value, or NULL.
func pointOf(ctx *sql.Context, ce sql.MySQLRangeColumnExpr) (v any, null, point bool) {
	if _, ok := ce.LowerBound.(sql.BelowNull); ok {
		_, ok := ce.UpperBound.(sql.AboveNull)
		return nil, true, ok
	}
	lo, ok := ce.LowerBound.(sql.Below)
	if !ok {
		return nil, false, false
	}
	hi, ok := ce.UpperBound.(sql.Above)
	if !ok {
		return nil, false, false
	}
	cmp, err := ce.Typ.Compare(ctx, lo.Key, hi.Key)
	if err != nil || cmp != 0 {
		return nil, false, false
	}
	return lo.Key, false, true
}

// columnInterval bounds the keys beginning with key whose next column lies in ce.
func columnInterval(ctx *sql.Context, key []byte, typ sql.Type, ce sql.MySQLRangeColumnExpr, prefix int64) (lower, upper []byte, empty bool, err error) {
	whole := prefixEnd(key)
	if len(key) == 0 {
		whole = nil
	}
	// A prefix index stores truncated values, so a bound on the value is only an inclusive bound on its prefix.
	inclusive := prefix > 0

	switch b := ce.LowerBound.(type) {
	case sql.BelowNull:
		lower = key
	case sql.AboveNull:
		lower = append(slices.Clone(key), 0x01)
	case sql.AboveAll:
		return nil, nil, true, nil
	case sql.Below:
		enc, ok, err := boundKey(ctx, typ, b.Key, prefix)
		if err != nil {
			return nil, nil, false, err
		}
		if ok {
			lower = append(slices.Clone(key), enc...)
		} else {
			lower = key
		}
	case sql.Above:
		enc, ok, err := boundKey(ctx, typ, b.Key, prefix)
		if err != nil {
			return nil, nil, false, err
		}
		switch {
		case !ok:
			lower = key
		case inclusive:
			lower = append(slices.Clone(key), enc...)
		default:
			lower = prefixEnd(append(slices.Clone(key), enc...))
		}
	default:
		lower = key
	}

	switch b := ce.UpperBound.(type) {
	case sql.AboveAll:
		upper = whole
	case sql.AboveNull:
		upper = append(slices.Clone(key), 0x01)
	case sql.BelowNull:
		return nil, nil, true, nil
	case sql.Above:
		enc, ok, err := boundKey(ctx, typ, b.Key, prefix)
		if err != nil {
			return nil, nil, false, err
		}
		if ok {
			upper = prefixEnd(append(slices.Clone(key), enc...))
		} else {
			upper = whole
		}
	case sql.Below:
		enc, ok, err := boundKey(ctx, typ, b.Key, prefix)
		if err != nil {
			return nil, nil, false, err
		}
		switch {
		case !ok:
			upper = whole
		case inclusive:
			upper = prefixEnd(append(slices.Clone(key), enc...))
		default:
			upper = append(slices.Clone(key), enc...)
		}
	default:
		upper = whole
	}
	if lower == nil {
		lower = []byte{}
	}
	return lower, upper, false, nil
}

// boundKey encodes a range bound as the column's key. It reports false when the value has no exact key in the
// column's type (it is out of the type's range, or it isn't integral for an integer column); the range is then
// widened, and GMS's filters remove the extra rows.
func boundKey(ctx *sql.Context, typ sql.Type, v any, prefix int64) ([]byte, bool, error) {
	if types.IsInteger(typ) || types.IsYear(typ) {
		switch n := v.(type) {
		case float32:
			if float32(int64(n)) != n {
				return nil, false, nil
			}
		case float64:
			if float64(int64(n)) != n {
				return nil, false, nil
			}
		case decimal.Decimal:
			if !n.Equal(n.Truncate(0)) {
				return nil, false, nil
			}
		}
	}
	conv, inRange, err := typ.Convert(ctx, v)
	if err != nil || inRange != sql.InRange {
		return nil, false, nil
	}
	enc, err := appendKey(ctx, nil, typ, truncate(typ, conv, prefix))
	if err != nil {
		return nil, false, nil
	}
	return enc, true, nil
}

// IndexAlterableTable.

var _ sql.IndexAlterableTable = (*Table)(nil)

// CreateIndex implements sql.IndexAlterableTable. Existing rows are indexed in the same transaction.
func (t *Table) CreateIndex(ctx *sql.Context, def sql.IndexDef) error {
	return t.createIndex(ctx, def, nil)
}

// createIndex adds an index to the table. complete fills in what the index's kind needs beyond its columns.
func (t *Table) createIndex(ctx *sql.Context, def sql.IndexDef, complete func(c *effects.Context, cur *tableDef, d *indexDef) error) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		cur, err := t.db.store.loadTable(ctx, c, tx.policy, tagTableSchemaWrite, t.def.addr, t.db.Name())
		if err != nil {
			return err
		}
		name := def.Name
		if name == "" {
			for _, col := range def.Columns {
				name += col.Name + "_"
			}
		}
		if strings.EqualFold(name, primaryIndexName) || slices.ContainsFunc(cur.indexes, func(d *indexDef) bool { return strings.EqualFold(d.name, name) }) {
			return sql.ErrDuplicateKey.New(name)
		}
		d := &indexDef{name: name, unique: def.IsUnique(), comment: def.Comment}
		switch def.Constraint {
		case sql.IndexConstraint_Fulltext:
			d.kind = indexKindFulltext
		case sql.IndexConstraint_Spatial:
			d.kind = indexKindSpatial
		case sql.IndexConstraint_Vector:
			d.kind = indexKindVector
		}
		for _, col := range def.Columns {
			o := cur.schema.Schema.IndexOfColName(col.Name)
			if o < 0 {
				return sql.ErrKeyColumnDoesNotExist.New(col.Name)
			}
			d.ordinals = append(d.ordinals, o)
			d.prefixes = append(d.prefixes, col.Length)
		}
		if complete != nil {
			if err := complete(c, cur, d); err != nil {
				return err
			}
		}

		err = t.db.store.alterTable(ctx, c, tx, cur.addr, t.db.Name(), func(rec *catalog.Table, _ *tableDef) error {
			n := rec.NextIndex() + 1
			rec.SetNextIndex(n)
			d.id = columnID(n)
			encodeIndex(graphBind(rec, indexSub(d.id), catalog.IndexType), d, cur.columnIDs)
			rec.Indexes().Append(d.id)
			return nil
		})
		if err != nil {
			return err
		}
		if d.kind == indexKindBTree {
			if err := t.db.store.buildIndex(ctx, c, tx, cur, d); err != nil {
				return err
			}
		}
		next, err := t.db.store.loadTable(ctx, c, tx.policy, tagTableSchemaWrite, cur.addr, t.db.Name())
		if err != nil {
			return err
		}
		t.def = next
		return nil
	})
}

// buildIndex creates index d's tree and adds every row of the table to it.
func (s *Store) buildIndex(ctx *sql.Context, c *effects.Context, tx *txn, def *tableDef, d *indexDef) error {
	addr := indexAddress(def.addr, d.id)
	if err := newDirectory(c, addr); err != nil {
		return err
	}
	tree := v2.Open(addr)
	entries, err := v2.Open(primaryAddress(def.addr)).Scan(c, nil, nil, 0)
	if err != nil {
		return err
	}
	for _, e := range entries {
		rowAddr := string(e.Value)
		row, _, found, err := readRow(ctx, c, tx.policy, tagRowScan, def, rowAddr)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		rowID, err := rowIDOf(def, rowAddr)
		if err != nil {
			return err
		}
		key, unique, err := indexKey(ctx, def, d, row, rowID)
		if err != nil {
			return err
		}
		if unique {
			if other, found, err := tree.Get(c, key); err != nil {
				return err
			} else if found {
				existing, _, _, err := readRow(ctx, c, tx.policy, tagUniqueCheck, def, string(other))
				if err != nil {
					return err
				}
				return sql.NewUniqueKeyErr(formatKey(row, d.ordinals), false, existing)
			}
		}
		if err := tree.Put(c, key, []byte(rowAddr)); err != nil {
			return err
		}
	}
	return nil
}

// DropIndex implements sql.IndexAlterableTable. The index's tree becomes unreachable.
func (t *Table) DropIndex(ctx *sql.Context, name string) error {
	if strings.EqualFold(name, primaryIndexName) {
		return fmt.Errorf("dropping the primary key is not supported yet")
	}
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		return t.db.store.alterTable(ctx, c, tx, t.def.addr, t.db.Name(), func(rec *catalog.Table, cur *tableDef) error {
			for _, d := range cur.indexes {
				if strings.EqualFold(d.name, name) {
					return removeID(rec.Indexes(), d.id)
				}
			}
			return sql.ErrIndexNotFound.New(name)
		})
	})
}

// RenameIndex implements sql.IndexAlterableTable.
func (t *Table) RenameIndex(ctx *sql.Context, from, to string) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		return t.db.store.alterTable(ctx, c, tx, t.def.addr, t.db.Name(), func(rec *catalog.Table, cur *tableDef) error {
			if slices.ContainsFunc(cur.indexes, func(d *indexDef) bool { return strings.EqualFold(d.name, to) && !strings.EqualFold(d.name, from) }) {
				return sql.ErrDuplicateKey.New(to)
			}
			for _, d := range cur.indexes {
				if strings.EqualFold(d.name, from) {
					graphBind(rec, indexSub(d.id), catalog.IndexType).SetName(to)
					return nil
				}
			}
			return sql.ErrIndexNotFound.New(from)
		})
	})
}
