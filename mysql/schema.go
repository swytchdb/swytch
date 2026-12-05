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
	"strconv"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/planbuilder"
	"github.com/swytchdb/engine/graph"

	"github.com/swytchdb/swytch/mysql/catalog"
)

const (
	tableKindBase   uint8 = 0
	tableKindHidden uint8 = 1
)

const (
	indexKindBTree uint8 = iota
	indexKindFulltext
	indexKindSpatial
	indexKindVector
)

// tableDef is a table's decoded definition at one version. It is immutable once built.
type tableDef struct {
	addr    string
	name    string
	dbName  string
	kind    uint8
	version int64
	// columnIDs are the stored identities of the schema's columns, in ordinal order.
	columnIDs []string
	schema    sql.PrimaryKeySchema
	// pkPrefixes are the primary key's prefix lengths, parallel to schema.PkOrdinals.
	pkPrefixes    []int64
	indexes       []*indexDef
	checks        []sql.CheckDefinition
	foreignKeys   []sql.ForeignKeyConstraint
	collation     sql.CollationID
	comment       string
	autoIncrement int // ordinal of the AUTO_INCREMENT column, or -1
}

type indexDef struct {
	id       string
	name     string
	unique   bool
	kind     uint8
	ordinals []int
	prefixes []int64
	comment  string
	fulltext map[string]string
}

func (d *tableDef) keyless() bool { return len(d.schema.PkOrdinals) == 0 }

// columnSub is the partition of a column's sub-record beneath its table record.
func columnSub(id string) string     { return "col:" + id }
func indexSub(id string) string      { return "idx:" + id }
func checkSub(id string) string      { return "chk:" + id }
func foreignKeySub(id string) string { return "fk:" + id }

// decodeTable builds the definition of the table record rec, stored at addr.
func decodeTable(ctx *sql.Context, addr, dbName string, rec *catalog.Table) (*tableDef, error) {
	d := &tableDef{
		addr:          addr,
		name:          rec.Name(),
		dbName:        dbName,
		kind:          rec.Kind(),
		version:       rec.Version(),
		comment:       rec.Comment(),
		autoIncrement: -1,
	}
	collation, err := sql.ParseCollation("", rec.Collation(), false)
	if err != nil {
		return nil, err
	}
	d.collation = collation

	ordinals := make(map[string]int)
	pk := make(map[string]bool)
	for _, id := range rec.PrimaryKey().Values() {
		pk[id] = true
	}
	var schema sql.Schema
	for i, id := range rec.Columns().Values() {
		c := bindColumn(rec, id)
		col, err := decodeColumn(ctx, d.name, dbName, c)
		if err != nil {
			return nil, fmt.Errorf("table %s column %s: %w", d.name, c.Name(), err)
		}
		col.PrimaryKey = pk[id]
		if col.AutoIncrement {
			d.autoIncrement = i
		}
		ordinals[id] = i
		d.columnIDs = append(d.columnIDs, id)
		schema = append(schema, col)
	}
	var pkOrdinals []int
	for _, id := range rec.PrimaryKey().Values() {
		pkOrdinals = append(pkOrdinals, ordinals[id])
	}
	d.schema = sql.NewPrimaryKeySchema(schema, pkOrdinals...)
	d.pkPrefixes = rec.PrimaryPrefixes().Values()

	for _, id := range rec.Indexes().Values() {
		ix := graphBind(rec, indexSub(id), catalog.IndexType)
		def := &indexDef{
			id:       id,
			name:     ix.Name(),
			unique:   ix.Unique(),
			kind:     ix.Kind(),
			prefixes: ix.Prefixes().Values(),
			comment:  ix.Comment(),
			fulltext: ix.Fulltext().Values(),
		}
		for _, colID := range ix.Columns().Values() {
			o, ok := ordinals[colID]
			if !ok {
				return nil, fmt.Errorf("index %s of table %s names an unknown column", def.name, d.name)
			}
			def.ordinals = append(def.ordinals, o)
		}
		d.indexes = append(d.indexes, def)
	}
	for _, id := range rec.Checks().Values() {
		c := graphBind(rec, checkSub(id), catalog.CheckType)
		d.checks = append(d.checks, sql.CheckDefinition{Name: c.Name(), CheckExpression: c.Expression(), Enforced: c.Enforced()})
	}
	for _, id := range rec.ForeignKeys().Values() {
		f := graphBind(rec, foreignKeySub(id), catalog.ForeignKeyType)
		d.foreignKeys = append(d.foreignKeys, sql.ForeignKeyConstraint{
			Name:           f.Name(),
			Database:       dbName,
			Table:          d.name,
			Columns:        f.Columns().Values(),
			ParentDatabase: f.ParentDatabase(),
			ParentTable:    f.ParentTable(),
			ParentColumns:  f.ParentColumns().Values(),
			OnUpdate:       sql.ForeignKeyReferentialAction(f.OnUpdate()),
			OnDelete:       sql.ForeignKeyReferentialAction(f.OnDelete()),
			IsResolved:     f.Resolved(),
		})
	}
	return d, nil
}

func bindColumn(rec *catalog.Table, id string) *catalog.Column {
	return graphBind(rec, columnSub(id), catalog.ColumnType)
}

// decodeColumn rebuilds a GMS column from its stored record.
func decodeColumn(ctx *sql.Context, table, db string, c *catalog.Column) (*sql.Column, error) {
	typ, err := planbuilder.ParseColumnTypeString(ctx, c.SqlType())
	if err != nil {
		return nil, err
	}
	col := &sql.Column{
		Name:           c.Name(),
		Type:           typ,
		Nullable:       c.Nullable(),
		Source:         table,
		DatabaseSource: db,
		AutoIncrement:  c.AutoIncrement(),
		Comment:        c.Comment(),
		Virtual:        c.Virtual(),
	}
	if c.HasDefault() {
		if col.Default, err = parseDefault(ctx, c.DefaultExpr(), typ, c.Nullable()); err != nil {
			return nil, err
		}
	}
	if e := c.Generated(); e != "" {
		if col.Generated, err = parseDefault(ctx, e, typ, c.Nullable()); err != nil {
			return nil, err
		}
	}
	if e := c.OnUpdate(); e != "" {
		if col.OnUpdate, err = parseDefault(ctx, e, typ, c.Nullable()); err != nil {
			return nil, err
		}
	}
	return col, nil
}

func parseDefault(ctx *sql.Context, expr string, typ sql.Type, nullable bool) (*sql.ColumnDefaultValue, error) {
	def, err := planbuilder.StringToColumnDefaultValue(ctx, expr)
	if err != nil {
		return nil, err
	}
	def.OutType = typ
	def.ReturnNil = nullable
	return def, nil
}

// encodeColumn writes a GMS column's definition into its record.
func encodeColumn(c *catalog.Column, col *sql.Column, since int64) {
	c.SetName(col.Name).
		SetSqlType(col.Type.String()).
		SetNullable(col.Nullable).
		SetAutoIncrement(col.AutoIncrement).
		SetComment(col.Comment).
		SetVirtual(col.Virtual).
		SetSince(since)
	c.SetHasDefault(col.Default != nil)
	if col.Default != nil {
		c.SetDefaultExpr(col.Default.String())
		c.SetDefaultLiteral(col.Default.IsLiteral())
	} else {
		c.SetDefaultExpr("")
	}
	if col.Generated != nil {
		c.SetGenerated(col.Generated.String())
	} else {
		c.SetGenerated("")
	}
	if col.OnUpdate != nil {
		c.SetOnUpdate(col.OnUpdate.String())
	} else {
		c.SetOnUpdate("")
	}
}

// encodeIndex writes an index definition into its record.
func encodeIndex(ix *catalog.Index, def *indexDef, columnIDs []string) {
	ix.SetName(def.name).SetUnique(def.unique).SetKind(def.kind).SetComment(def.comment)
	ids := make([]string, len(def.ordinals))
	for i, o := range def.ordinals {
		ids[i] = columnIDs[o]
	}
	ix.Columns().Replace(ids...)
	ix.Prefixes().Replace(def.prefixes...)
	if len(def.fulltext) > 0 {
		ix.Fulltext().Replace(def.fulltext)
	}
}

func columnID(n uint32) string { return strconv.FormatUint(uint64(n), 36) }

// removeID removes id from a list of sub-record IDs.
func removeID(l *graph.ListField[string], id string) error {
	i := slices.Index(l.Values(), id)
	if i < 0 {
		return fmt.Errorf("sub-record %s is not listed", id)
	}
	l.Remove(i)
	return nil
}
