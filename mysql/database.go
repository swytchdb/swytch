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
	"sort"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/swytchdb/engine/effects"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// Provider is the database provider of a Store.
type Provider struct {
	store *Store
}

var (
	_ sql.DatabaseProvider         = (*Provider)(nil)
	_ sql.MutableDatabaseProvider  = (*Provider)(nil)
	_ sql.CollatedDatabaseProvider = (*Provider)(nil)
)

// NewProvider returns the database provider of store.
func NewProvider(store *Store) *Provider { return &Provider{store: store} }

// Database implements sql.DatabaseProvider.
func (p *Provider) Database(ctx *sql.Context, name string) (sql.Database, error) {
	var db *Database
	err := p.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		ref, ok, err := p.store.lookupDatabase(c, t.policy, name)
		if err != nil {
			return err
		}
		if !ok {
			return sql.ErrDatabaseNotFound.New(name)
		}
		db = &Database{store: p.store, ref: ref}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return db, nil
}

// HasDatabase implements sql.DatabaseProvider.
func (p *Provider) HasDatabase(ctx *sql.Context, name string) bool {
	_, err := p.Database(ctx, name)
	return err == nil
}

// AllDatabases implements sql.DatabaseProvider.
func (p *Provider) AllDatabases(ctx *sql.Context) []sql.Database {
	var dbs []sql.Database
	_ = p.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		refs, err := p.store.listDatabases(c, t.policy)
		if err != nil {
			return err
		}
		for _, ref := range refs {
			dbs = append(dbs, &Database{store: p.store, ref: ref})
		}
		return nil
	})
	sort.Slice(dbs, func(i, j int) bool { return strings.ToLower(dbs[i].Name()) < strings.ToLower(dbs[j].Name()) })
	return dbs
}

// CreateDatabase implements sql.MutableDatabaseProvider.
func (p *Provider) CreateDatabase(ctx *sql.Context, name string) error {
	return p.CreateCollatedDatabase(ctx, name, sql.Collation_Default)
}

// CreateCollatedDatabase implements sql.CollatedDatabaseProvider.
func (p *Provider) CreateCollatedDatabase(ctx *sql.Context, name string, collation sql.CollationID) error {
	return p.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		return p.store.createDatabase(c, name, collation)
	})
}

// DropDatabase implements sql.MutableDatabaseProvider. The database's objects become unreachable with it.
func (p *Provider) DropDatabase(ctx *sql.Context, name string) error {
	return p.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		return p.store.dropDatabase(c, name)
	})
}

// Database is one SQL database.
type Database struct {
	store *Store
	ref   *databaseRef
}

var (
	_ sql.Database         = (*Database)(nil)
	_ sql.TableCreator     = (*Database)(nil)
	_ sql.TableDropper     = (*Database)(nil)
	_ sql.TableRenamer     = (*Database)(nil)
	_ sql.CollatedDatabase = (*Database)(nil)
)

// Name implements sql.Nameable.
func (d *Database) Name() string { return d.ref.name }

// GetTableInsensitive implements sql.Database. It also finds hidden auxiliary tables, which GMS's FULLTEXT
// implementation resolves by name.
func (d *Database) GetTableInsensitive(ctx *sql.Context, name string) (sql.Table, bool, error) {
	var table *Table
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		v, ok, err := directoryGet(c, tablesAddress(d.ref.addr), name)
		if err != nil || !ok {
			return err
		}
		ref, err := decodeTableRef(v)
		if err != nil {
			return err
		}
		def, err := d.store.loadTable(ctx, c, t.policy, tagTableSchemaRead, ref.addr, d.ref.name)
		if err != nil {
			return err
		}
		table = &Table{db: d, def: def}
		return nil
	})
	if err != nil || table == nil {
		return nil, false, err
	}
	return table, true, nil
}

// GetTableNames implements sql.Database. Hidden auxiliary tables are not listed.
func (d *Database) GetTableNames(ctx *sql.Context) ([]string, error) {
	var names []string
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		entries, err := directoryList(c, tablesAddress(d.ref.addr))
		if err != nil {
			return err
		}
		for _, e := range entries {
			ref, err := decodeTableRef(e.Value)
			if err != nil {
				return err
			}
			if ref.kind == tableKindHidden {
				continue
			}
			def, err := d.store.loadTable(ctx, c, t.policy, tagTableList, ref.addr, d.ref.name)
			if err != nil {
				return err
			}
			names = append(names, def.name)
		}
		return nil
	})
	return names, err
}

// GetCollation implements sql.CollatedDatabase.
func (d *Database) GetCollation(ctx *sql.Context) sql.CollationID { return d.ref.collation }

// SetCollation implements sql.CollatedDatabase.
func (d *Database) SetCollation(ctx *sql.Context, collation sql.CollationID) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		g := newGraph()
		node, err := g.GetNode(d.ref.addr, c, catalog.DatabaseType)
		if err != nil {
			return err
		}
		node.Value().SetCollation(collation.Name())
		d.ref.collation = collation
		return emitNodes(c, g, writesOf(d.ref.addr, updateKind))
	})
}

// CreateTable implements sql.TableCreator.
func (d *Database) CreateTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, collation sql.CollationID, comment string) error {
	return d.createTable(ctx, name, tableKindBase, schema, nil, collation, comment)
}

// CreateIndexedTable implements sql.IndexedTableCreator.
func (d *Database) CreateIndexedTable(ctx *sql.Context, name string, schema sql.PrimaryKeySchema, idxDef sql.IndexDef, collation sql.CollationID, comment string) error {
	prefixes := make([]int64, len(idxDef.Columns))
	for i, c := range idxDef.Columns {
		prefixes[i] = c.Length
	}
	return d.createTable(ctx, name, tableKindBase, schema, prefixes, collation, comment)
}

func (d *Database) createTable(ctx *sql.Context, name string, kind uint8, schema sql.PrimaryKeySchema, pkPrefixes []int64, collation sql.CollationID, comment string) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		dir := tablesAddress(d.ref.addr)
		if _, exists, err := directoryGet(c, dir, name); err != nil {
			return err
		} else if exists {
			return sql.ErrTableAlreadyExists.New(name)
		}
		if collation == sql.Collation_Unspecified {
			collation = d.ref.collation
		}
		addr := tableAddress(newID())
		rec := catalog.NewTable().
			SetName(name).
			SetDatabase(d.ref.addr).
			SetKind(kind).
			SetVersion(1).
			SetCollation(collation.Name()).
			SetComment(comment)
		ids := make([]string, len(schema.Schema))
		for i, col := range schema.Schema {
			ids[i] = columnID(uint32(i + 1))
			encodeColumn(bindColumn(rec, ids[i]), col, 1)
		}
		rec.SetNextColumn(uint32(len(schema.Schema) + 1))
		rec.Columns().Replace(ids...)
		pk := make([]string, len(schema.PkOrdinals))
		for i, o := range schema.PkOrdinals {
			pk[i] = ids[o]
		}
		rec.PrimaryKey().Replace(pk...)
		if len(pkPrefixes) == len(pk) {
			rec.PrimaryPrefixes().Replace(pkPrefixes...)
		}
		g := newGraph()
		g.CreateNode(addr, rec)
		if err := emitNodes(c, g, writesOf(addr, insertKind)); err != nil {
			return err
		}
		if err := newDirectory(c, primaryAddress(addr)); err != nil {
			return err
		}
		if len(pk) == 0 {
			if err := newDirectory(c, contentAddress(addr)); err != nil {
				return err
			}
		}
		return v2.Open(dir).Put(c, []byte(fold(name)), encodeTableRef(kind, addr))
	})
}

// DropTable implements sql.TableDropper. The table's rows and indexes become unreachable with it.
func (d *Database) DropTable(ctx *sql.Context, name string) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		found, err := v2.Open(tablesAddress(d.ref.addr)).Delete(c, []byte(fold(name)))
		if err != nil {
			return err
		}
		if !found {
			return sql.ErrTableNotFound.New(name)
		}
		return nil
	})
}

// RenameTable implements sql.TableRenamer. The table keeps its identity, rows and indexes.
func (d *Database) RenameTable(ctx *sql.Context, oldName, newName string) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		dir := v2.Open(tablesAddress(d.ref.addr))
		v, ok, err := dir.Get(c, []byte(fold(oldName)))
		if err != nil {
			return err
		}
		if !ok {
			return sql.ErrTableNotFound.New(oldName)
		}
		if fold(oldName) != fold(newName) {
			if _, exists, err := dir.Get(c, []byte(fold(newName))); err != nil {
				return err
			} else if exists {
				return sql.ErrTableAlreadyExists.New(newName)
			}
			if _, err := dir.Delete(c, []byte(fold(oldName))); err != nil {
				return err
			}
			if err := dir.Put(c, []byte(fold(newName)), v); err != nil {
				return err
			}
		}
		ref, err := decodeTableRef(v)
		if err != nil {
			return err
		}
		return d.store.alterTable(ctx, c, t, ref.addr, d.ref.name, func(rec *catalog.Table, def *tableDef) error {
			rec.SetName(newName)
			return nil
		})
	})
}

// alterTable changes a table's definition and advances its version.
func (s *Store) alterTable(ctx *sql.Context, c *effects.Context, t *txn, addr, dbName string, f func(rec *catalog.Table, def *tableDef) error) error {
	def, err := s.loadTable(ctx, c, t.policy, tagTableSchemaWrite, addr, dbName)
	if err != nil {
		return err
	}
	g := newGraph()
	node, err := g.GetNode(addr, c, catalog.TableType)
	if err != nil {
		return err
	}
	rec := node.Value()
	if err := f(rec, def); err != nil {
		return err
	}
	rec.SetVersion(rec.Version() + 1)
	return emitNodes(c, g, writesOf(addr, updateKind))
}
