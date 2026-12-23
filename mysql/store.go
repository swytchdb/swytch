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
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/engine/graph"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// Store is the SQL catalog and data of one engine.
type Store struct {
	// Closing the listener leaves accepted connections live. Let their
	// admitted commands finish concurrently before the final checkpoint.
	commands sync.RWMutex
	stopping bool
	engine   *effects.Engine
	rowIDs   rowIDs
	// defs caches decoded table definitions by address and version. A definition is read (and observed) in every
	// transaction that uses it; the cache only saves decoding it again.
	defs sync.Map // defKey -> *tableDef
}

type defKey struct {
	addr    string
	version int64
}

// NewStore returns the SQL store of engine.
func NewStore(engine *effects.Engine) *Store {
	s := &Store{engine: engine}
	s.rowIDs.node = uint64(engine.NodeID())
	return s
}

// Bootstrap creates the database directory if no node has created it yet.
func (s *Store) Bootstrap() error {
	return s.retry(context.Background(), func(c *effects.Context) (bool, error) {
		tree, err := v2.Create(c, databasesAddress, v2.Options{})
		if errors.Is(err, v2.ErrExists) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, tree.Initialize(c)
	})
}

// retry runs f in its own transaction, again from the start whenever a concurrent transaction wins. f reports
// whether it wrote anything.
func (s *Store) retry(ctx context.Context, f func(c *effects.Context) (bool, error)) error {
	return retryTransaction(ctx, nil, func(_ int) (bool, error) {
		c := s.engine.NewContext()
		c.BeginTx()
		wrote, err := f(c)
		if err != nil || !wrote {
			c.Abort()
			return false, err
		}
		if err = c.Flush(); err != nil {
			c.Abort()
		}
		return errors.Is(err, effects.ErrTxnAborted), err
	})
}

// Directories map folded names to addresses. A table directory's value is the table's kind followed by its address.

func newDirectory(c *effects.Context, addr string) error {
	tree, err := v2.Create(c, addr, v2.Options{})
	if err != nil {
		return err
	}
	return tree.Initialize(c)
}

func directoryGet(c *effects.Context, dir, name string) ([]byte, bool, error) {
	return v2.Open(dir).Get(c, []byte(fold(name)))
}

func directoryList(c *effects.Context, dir string) ([]v2.Entry, error) {
	return v2.Open(dir).Scan(c, nil, nil, 0)
}

// databaseRef is a database's identity as its directory entry gives it.
type databaseRef struct {
	addr      string
	name      string
	collation sql.CollationID
}

func loadDatabase(c *effects.Context, policy IsolationPolicy, addr string) (*databaseRef, error) {
	g := newGraph()
	node, err := g.GetNodeForPredicate(addr, c, catalog.DatabaseType)
	if err != nil {
		return nil, err
	}
	if err := observe(c, policy, tagDatabaseRecord, addr); err != nil {
		return nil, err
	}
	rec := node.Value()
	collation, err := sql.ParseCollation("", rec.Collation(), false)
	if err != nil {
		return nil, err
	}
	return &databaseRef{addr: addr, name: rec.Name(), collation: collation}, nil
}

// observe records an observation of the whole value at addr, which was read through a graph node.
func observe(c *effects.Context, policy IsolationPolicy, tag, addr string) error {
	if !policy.Observe(tag) {
		return nil
	}
	return observeAll(c, addr)
}

func (s *Store) lookupDatabase(c *effects.Context, policy IsolationPolicy, name string) (*databaseRef, bool, error) {
	addr, ok, err := directoryGet(c, databasesAddress, name)
	if err != nil || !ok {
		return nil, false, err
	}
	db, err := loadDatabase(c, policy, string(addr))
	return db, err == nil, err
}

func (s *Store) listDatabases(c *effects.Context, policy IsolationPolicy) ([]*databaseRef, error) {
	entries, err := directoryList(c, databasesAddress)
	if err != nil {
		return nil, err
	}
	dbs := make([]*databaseRef, 0, len(entries))
	for _, e := range entries {
		db, err := loadDatabase(c, policy, string(e.Value))
		if err != nil {
			return nil, err
		}
		dbs = append(dbs, db)
	}
	return dbs, nil
}

func (s *Store) createDatabase(c *effects.Context, name string, collation sql.CollationID) error {
	if _, exists, err := directoryGet(c, databasesAddress, name); err != nil {
		return err
	} else if exists {
		return sql.ErrDatabaseExists.New(name)
	}
	addr := databaseAddress(newID())
	g := newGraph()
	rec := catalog.NewDatabase().SetName(name).SetCollation(collation.Name())
	g.CreateNode(addr, rec)
	if err := emitNodes(c, g, writesOf(addr, insertKind)); err != nil {
		return err
	}
	for _, dir := range []string{tablesAddress(addr), viewsAddress(addr), triggersAddress(addr), proceduresAddress(addr), functionsAddress(addr), eventsAddress(addr), foreignKeysAddress(addr)} {
		if err := newDirectory(c, dir); err != nil {
			return err
		}
	}
	return v2.Open(databasesAddress).Put(c, []byte(fold(name)), []byte(addr))
}

func (s *Store) dropDatabase(c *effects.Context, name string) error {
	found, err := v2.Open(databasesAddress).Delete(c, []byte(fold(name)))
	if err != nil {
		return err
	}
	if !found {
		return sql.ErrDatabaseNotFound.New(name)
	}
	return nil
}

// tableRef is a table's directory entry.
type tableRef struct {
	addr string
	kind uint8
}

func decodeTableRef(v []byte) (tableRef, error) {
	if len(v) < 1 {
		return tableRef{}, fmt.Errorf("invalid table directory entry")
	}
	return tableRef{kind: v[0], addr: string(v[1:])}, nil
}

func encodeTableRef(kind uint8, addr string) []byte {
	return append([]byte{kind}, addr...)
}

// loadTable reads a table's definition, observing it under tag.
func (s *Store) loadTable(ctx *sql.Context, c *effects.Context, policy IsolationPolicy, tag, addr, dbName string) (*tableDef, error) {
	g := newGraph()
	node, err := g.GetNodeForPredicate(addr, c, catalog.TableType)
	if err != nil {
		return nil, err
	}
	if err := observe(c, policy, tag, addr); err != nil {
		return nil, err
	}
	rec := node.Value()
	key := defKey{addr: addr, version: rec.Version()}
	if d, ok := s.defs.Load(key); ok && d.(*tableDef).dbName == dbName {
		return d.(*tableDef), nil
	}
	d, err := decodeTable(ctx, addr, dbName, rec)
	if err != nil {
		return nil, err
	}
	s.defs.Store(key, d)
	return d, nil
}

func graphBind[T graph.Value](rec *catalog.Table, name string, typ graph.Type[T]) T {
	return graph.Bind(rec.Runtime(), name, typ)
}
