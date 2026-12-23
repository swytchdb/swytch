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
	"sort"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/swytchdb/engine/effects"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// Foreign keys are stored; GMS enforces them, through the tables' indexes and editors. Enforcement reads the parent or
// child rows in the statement's transaction, so it sees the statement's own writes and observes what it checked.

var (
	_ sql.ForeignKeyTable     = (*Table)(nil)
	_ sql.ForeignKeyEditor    = (*editor)(nil)
	_ sql.CheckTable          = (*Table)(nil)
	_ sql.CheckAlterableTable = (*Table)(nil)
)

func encodeForeignKey(rec *catalog.ForeignKey, fk sql.ForeignKeyConstraint) {
	rec.SetName(fk.Name).SetTable(fk.Table).SetParentDatabase(fk.ParentDatabase).SetParentTable(fk.ParentTable).
		SetOnUpdate(string(fk.OnUpdate)).SetOnDelete(string(fk.OnDelete)).SetResolved(fk.IsResolved)
	rec.Columns().Replace(fk.Columns...)
	rec.ParentColumns().Replace(fk.ParentColumns...)
}

func decodeForeignKey(db string, rec *catalog.ForeignKey) sql.ForeignKeyConstraint {
	return sql.ForeignKeyConstraint{
		Name:           rec.Name(),
		Database:       db,
		Table:          rec.Table(),
		Columns:        rec.Columns().Values(),
		ParentDatabase: rec.ParentDatabase(),
		ParentTable:    rec.ParentTable(),
		ParentColumns:  rec.ParentColumns().Values(),
		OnUpdate:       sql.ForeignKeyReferentialAction(rec.OnUpdate()),
		OnDelete:       sql.ForeignKeyReferentialAction(rec.OnDelete()),
		IsResolved:     rec.Resolved(),
	}
}

// foreignKeys returns the database's foreign keys that keep reports true, in name order.
func (d *Database) foreignKeys(ctx *sql.Context, keep func(sql.ForeignKeyConstraint) bool) ([]sql.ForeignKeyConstraint, error) {
	var out []sql.ForeignKeyConstraint
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		entries, err := directoryList(c, foreignKeysAddress(d.ref.addr))
		if err != nil {
			return err
		}
		for _, e := range entries {
			node, err := newGraph().GetNodeForPredicate(string(e.Value), c, catalog.ForeignKeyType)
			if err != nil {
				return err
			}
			if err := observe(c, t.policy, tagForeignKeyCheck, string(e.Value)); err != nil {
				return err
			}
			if fk := decodeForeignKey(d.Name(), node.Value()); keep(fk) {
				out = append(out, fk)
			}
		}
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, err
}

// GetDeclaredForeignKeys implements sql.ForeignKeyTable.
func (t *Table) GetDeclaredForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	return t.db.foreignKeys(ctx, func(fk sql.ForeignKeyConstraint) bool { return strings.EqualFold(fk.Table, t.def.name) })
}

// GetReferencedForeignKeys implements sql.ForeignKeyTable. As in GMS's own backend, only foreign keys of the table's
// database are found.
func (t *Table) GetReferencedForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	return t.db.foreignKeys(ctx, func(fk sql.ForeignKeyConstraint) bool {
		return strings.EqualFold(fk.ParentTable, t.def.name) && strings.EqualFold(fk.ParentDatabase, t.db.Name())
	})
}

// AddForeignKey implements sql.ForeignKeyTable. Foreign key names are unique within a database.
func (t *Table) AddForeignKey(ctx *sql.Context, fk sql.ForeignKeyConstraint) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		return t.db.putForeignKey(c, fk)
	})
}

func (d *Database) putForeignKey(c *effects.Context, fk sql.ForeignKeyConstraint) error {
	dir := v2.Open(foreignKeysAddress(d.ref.addr))
	key := []byte(fold(fk.Name))
	if _, found, err := dir.Get(c, key); err != nil {
		return err
	} else if found {
		return sql.ErrForeignKeyDuplicateName.New(fk.Name)
	}
	addr := foreignKeyAddress(d.ref.addr, newID())
	rec := catalog.NewForeignKey()
	encodeForeignKey(rec, fk)
	g := newGraph()
	g.CreateNode(addr, rec)
	if err := emitNodes(c, g, writesOf(addr, insertKind)); err != nil {
		return err
	}
	return dir.Put(c, key, []byte(addr))
}

// DropForeignKey implements sql.ForeignKeyTable.
func (t *Table) DropForeignKey(ctx *sql.Context, name, table, _ string) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		found, err := v2.Open(foreignKeysAddress(t.db.ref.addr)).Delete(c, []byte(fold(name)))
		if err != nil {
			return err
		}
		if !found {
			return sql.ErrForeignKeyNotFound.New(name, table)
		}
		return nil
	})
}

// UpdateForeignKey implements sql.ForeignKeyTable.
func (t *Table) UpdateForeignKey(ctx *sql.Context, name string, fk sql.ForeignKeyConstraint) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		if _, err := v2.Open(foreignKeysAddress(t.db.ref.addr)).Delete(c, []byte(fold(name))); err != nil {
			return err
		}
		return t.db.putForeignKey(c, fk)
	})
}

// CreateIndexForForeignKey implements sql.ForeignKeyTable.
func (t *Table) CreateIndexForForeignKey(ctx *sql.Context, def sql.IndexDef) error {
	return t.CreateIndex(ctx, def)
}

// GetForeignKeyEditor implements sql.ForeignKeyTable.
func (t *Table) GetForeignKeyEditor(ctx *sql.Context) sql.ForeignKeyEditor { return t.editor(ctx) }

func (e *editor) IndexedAccess(ctx *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	return e.table.IndexedAccess(ctx, lookup)
}

func (e *editor) GetIndexes(ctx *sql.Context) ([]sql.Index, error) { return e.table.GetIndexes(ctx) }

func (e *editor) PreciseMatch() bool { return e.table.PreciseMatch() }

// Checks.

// GetChecks implements sql.CheckTable.
func (t *Table) GetChecks(*sql.Context) ([]sql.CheckDefinition, error) { return t.def.checks, nil }

// CreateCheck implements sql.CheckAlterableTable.
func (t *Table) CreateCheck(ctx *sql.Context, check *sql.CheckDefinition) error {
	return t.alter(ctx, func(rec *catalog.Table, cur *tableDef) error {
		name := check.Name
		if name == "" {
			for i := 1; ; i++ {
				name = fmt.Sprintf("%s_chk_%d", cur.name, i)
				if !hasCheck(cur, name) {
					break
				}
			}
		} else if hasCheck(cur, name) {
			return sql.ErrDuplicateCheckName.New(name)
		}
		n := rec.NextConstraint() + 1
		rec.SetNextConstraint(n)
		id := columnID(n)
		graphBind(rec, checkSub(id), catalog.CheckType).SetName(name).SetExpression(check.CheckExpression).SetEnforced(check.Enforced)
		rec.Checks().Append(id)
		return nil
	})
}

func hasCheck(def *tableDef, name string) bool {
	for _, c := range def.checks {
		if strings.EqualFold(c.Name, name) {
			return true
		}
	}
	return false
}

// DropCheck implements sql.CheckAlterableTable.
func (t *Table) DropCheck(ctx *sql.Context, name string) error {
	return t.alter(ctx, func(rec *catalog.Table, cur *tableDef) error {
		for _, id := range rec.Checks().Values() {
			if strings.EqualFold(graphBind(rec, checkSub(id), catalog.CheckType).Name(), name) {
				return removeID(rec.Checks(), id)
			}
		}
		return fmt.Errorf("check '%s' was not found on the table", name)
	})
}

// alter changes the table's definition in the statement's transaction, and uses the new definition from then on.
func (t *Table) alter(ctx *sql.Context, f func(rec *catalog.Table, cur *tableDef) error) error {
	return t.db.store.inTxn(ctx, true, func(tx *txn, c *effects.Context) error {
		if err := t.db.store.alterTable(ctx, c, tx, t.def.addr, t.db.Name(), f); err != nil {
			return err
		}
		next, err := t.db.store.loadTable(ctx, c, tx.policy, tagTableSchemaWrite, t.def.addr, t.db.Name())
		if err != nil {
			return err
		}
		t.def = next
		return nil
	})
}
