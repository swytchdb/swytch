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
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	vmysql "github.com/dolthub/vitess/go/mysql"
	"github.com/swytchdb/engine/effects"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// Stored definitions (views, triggers, procedures, functions) are records at their own addresses, named in a
// per-kind directory of their database. GMS parses and runs them; storage keeps their text.

const (
	definitionView uint8 = iota
	definitionTrigger
	definitionProcedure
	definitionFunction
)

// errTriggerExists is MySQL's ER_TRG_ALREADY_EXISTS.
const errTriggerExists = 1359

var (
	_ sql.ViewDatabase            = (*Database)(nil)
	_ sql.TriggerDatabase         = (*Database)(nil)
	_ sql.StoredProcedureDatabase = (*Database)(nil)
	_ sql.StoredFunctionDatabase  = (*Database)(nil)
)

func (d *Database) definitionDirectory(kind uint8) string {
	switch kind {
	case definitionView:
		return viewsAddress(d.ref.addr)
	case definitionTrigger:
		return triggersAddress(d.ref.addr)
	case definitionProcedure:
		return proceduresAddress(d.ref.addr)
	default:
		return functionsAddress(d.ref.addr)
	}
}

// definitionKey is a definition's directory key. Trigger names are case-sensitive in MySQL; the others are not.
func definitionKey(kind uint8, name string) []byte {
	if kind == definitionTrigger {
		return []byte(name)
	}
	return []byte(fold(name))
}

func (d *Database) createDefinition(ctx *sql.Context, rec *catalog.Definition, exists error) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		dir := v2.Open(d.definitionDirectory(rec.Kind()))
		key := definitionKey(rec.Kind(), rec.Name())
		if _, found, err := dir.Get(c, key); err != nil {
			return err
		} else if found {
			return exists
		}
		addr := definitionAddress(d.ref.addr, newID())
		g := newGraph()
		g.CreateNode(addr, rec)
		if err := emitNodes(c, g, writesOf(addr, insertKind)); err != nil {
			return err
		}
		return dir.Put(c, key, []byte(addr))
	})
}

func (d *Database) dropDefinition(ctx *sql.Context, kind uint8, name string, missing error) error {
	return d.store.inTxn(ctx, true, func(t *txn, c *effects.Context) error {
		found, err := v2.Open(d.definitionDirectory(kind)).Delete(c, definitionKey(kind, name))
		if err != nil {
			return err
		}
		if !found {
			return missing
		}
		return nil
	})
}

func readDefinition(c *effects.Context, policy IsolationPolicy, tag, addr string) (*catalog.Definition, error) {
	node, err := newGraph().GetNodeForPredicate(addr, c, catalog.DefinitionType)
	if err != nil {
		return nil, err
	}
	if err := observe(c, policy, tag, addr); err != nil {
		return nil, err
	}
	return node.Value(), nil
}

func (d *Database) getDefinition(ctx *sql.Context, kind uint8, name string) (*catalog.Definition, bool, error) {
	var rec *catalog.Definition
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		addr, found, err := v2.Open(d.definitionDirectory(kind)).Get(c, definitionKey(kind, name))
		if err != nil || !found {
			return err
		}
		rec, err = readDefinition(c, t.policy, tagDefinitionLookup, string(addr))
		return err
	})
	return rec, rec != nil, err
}

// listDefinitions returns a kind's definitions in the order they were created.
func (d *Database) listDefinitions(ctx *sql.Context, kind uint8) ([]*catalog.Definition, error) {
	var out []*catalog.Definition
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		entries, err := directoryList(c, d.definitionDirectory(kind))
		if err != nil {
			return err
		}
		for _, e := range entries {
			rec, err := readDefinition(c, t.policy, tagDefinitionList, string(e.Value))
			if err != nil {
				return err
			}
			out = append(out, rec)
		}
		return nil
	})
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt() < out[j].CreatedAt() })
	return out, err
}

func nanos(t time.Time) int64 {
	if t.IsZero() {
		t = time.Now()
	}
	return t.UnixNano()
}

func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// Views.

func (d *Database) CreateView(ctx *sql.Context, name string, selectStatement, createViewStmt string) error {
	mode := sql.LoadSqlMode(ctx).String()
	rec := catalog.NewDefinition().SetKind(definitionView).SetName(name).SetText(selectStatement).
		SetCreate(createViewStmt).SetSqlMode(mode).SetCreatedAt(nanos(time.Time{}))
	return d.createDefinition(ctx, rec, sql.ErrExistingView.New(d.Name(), name))
}

func (d *Database) DropView(ctx *sql.Context, name string) error {
	return d.dropDefinition(ctx, definitionView, name, sql.ErrViewDoesNotExist.New(d.Name(), name))
}

func viewOf(rec *catalog.Definition) sql.ViewDefinition {
	return sql.ViewDefinition{Name: rec.Name(), TextDefinition: rec.Text(), CreateViewStatement: rec.Create(), SqlMode: rec.SqlMode()}
}

func (d *Database) GetViewDefinition(ctx *sql.Context, name string) (sql.ViewDefinition, bool, error) {
	rec, found, err := d.getDefinition(ctx, definitionView, name)
	if err != nil || !found {
		return sql.ViewDefinition{}, false, err
	}
	return viewOf(rec), true, nil
}

func (d *Database) AllViews(ctx *sql.Context) ([]sql.ViewDefinition, error) {
	recs, err := d.listDefinitions(ctx, definitionView)
	var out []sql.ViewDefinition
	for _, rec := range recs {
		out = append(out, viewOf(rec))
	}
	return out, err
}

// Triggers.

func (d *Database) GetTriggers(ctx *sql.Context) ([]sql.TriggerDefinition, error) {
	recs, err := d.listDefinitions(ctx, definitionTrigger)
	var out []sql.TriggerDefinition
	for _, rec := range recs {
		out = append(out, sql.TriggerDefinition{Name: rec.Name(), CreateStatement: rec.Text(), CreatedAt: fromNanos(rec.CreatedAt()), SqlMode: rec.SqlMode()})
	}
	return out, err
}

func (d *Database) CreateTrigger(ctx *sql.Context, def sql.TriggerDefinition) error {
	rec := catalog.NewDefinition().SetKind(definitionTrigger).SetName(def.Name).SetText(def.CreateStatement).
		SetSqlMode(def.SqlMode).SetCreatedAt(nanos(def.CreatedAt))
	return d.createDefinition(ctx, rec, vmysql.NewSQLError(errTriggerExists, "HY000", "Trigger already exists"))
}

func (d *Database) DropTrigger(ctx *sql.Context, name string) error {
	return d.dropDefinition(ctx, definitionTrigger, name, sql.ErrTriggerDoesNotExist.New(name))
}

// Stored procedures.

func procedureOf(rec *catalog.Definition) sql.StoredProcedureDetails {
	return sql.StoredProcedureDetails{Name: rec.Name(), CreateStatement: rec.Text(), CreatedAt: fromNanos(rec.CreatedAt()),
		ModifiedAt: fromNanos(rec.ModifiedAt()), SqlMode: rec.SqlMode()}
}

func (d *Database) GetStoredProcedure(ctx *sql.Context, name string) (sql.StoredProcedureDetails, bool, error) {
	rec, found, err := d.getDefinition(ctx, definitionProcedure, name)
	if err != nil || !found {
		return sql.StoredProcedureDetails{}, false, err
	}
	return procedureOf(rec), true, nil
}

func (d *Database) GetStoredProcedures(ctx *sql.Context) ([]sql.StoredProcedureDetails, error) {
	recs, err := d.listDefinitions(ctx, definitionProcedure)
	var out []sql.StoredProcedureDetails
	for _, rec := range recs {
		out = append(out, procedureOf(rec))
	}
	return out, err
}

func (d *Database) SaveStoredProcedure(ctx *sql.Context, spd sql.StoredProcedureDetails) error {
	rec := catalog.NewDefinition().SetKind(definitionProcedure).SetName(spd.Name).SetText(spd.CreateStatement).
		SetSqlMode(spd.SqlMode).SetCreatedAt(nanos(spd.CreatedAt)).SetModifiedAt(nanos(spd.ModifiedAt))
	return d.createDefinition(ctx, rec, sql.ErrStoredProcedureAlreadyExists.New(spd.Name))
}

func (d *Database) DropStoredProcedure(ctx *sql.Context, name string) error {
	return d.dropDefinition(ctx, definitionProcedure, name, sql.ErrStoredProcedureDoesNotExist.New(name))
}

// Stored functions.

func functionOf(rec *catalog.Definition) sql.StoredFunctionDetails {
	return sql.StoredFunctionDetails{Name: rec.Name(), CreateStatement: rec.Text(), CreatedAt: fromNanos(rec.CreatedAt()),
		ModifiedAt: fromNanos(rec.ModifiedAt()), SqlMode: rec.SqlMode()}
}

func (d *Database) GetStoredFunction(ctx *sql.Context, name string) (sql.StoredFunctionDetails, bool, error) {
	rec, found, err := d.getDefinition(ctx, definitionFunction, name)
	if err != nil || !found {
		return sql.StoredFunctionDetails{}, false, err
	}
	return functionOf(rec), true, nil
}

func (d *Database) GetStoredFunctions(ctx *sql.Context) ([]sql.StoredFunctionDetails, error) {
	recs, err := d.listDefinitions(ctx, definitionFunction)
	var out []sql.StoredFunctionDetails
	for _, rec := range recs {
		out = append(out, functionOf(rec))
	}
	return out, err
}

func (d *Database) SaveStoredFunction(ctx *sql.Context, sfd sql.StoredFunctionDetails) error {
	rec := catalog.NewDefinition().SetKind(definitionFunction).SetName(sfd.Name).SetText(sfd.CreateStatement).
		SetSqlMode(sfd.SqlMode).SetCreatedAt(nanos(sfd.CreatedAt)).SetModifiedAt(nanos(sfd.ModifiedAt))
	return d.createDefinition(ctx, rec, sql.ErrStoredFunctionAlreadyExists.New(sfd.Name))
}

func (d *Database) DropStoredFunction(ctx *sql.Context, name string) error {
	return d.dropDefinition(ctx, definitionFunction, name, sql.ErrStoredFunctionDoesNotExist.New(name))
}
