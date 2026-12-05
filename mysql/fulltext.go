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
	"strconv"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/fulltext"
	"github.com/swytchdb/engine/effects"
	v2 "github.com/swytchdb/engine/graph/bplus/v2"

	"github.com/swytchdb/swytch/mysql/catalog"
)

// GMS implements FULLTEXT indexes with five auxiliary tables per index, which it creates, fills and reads as ordinary
// tables. Storage records their names on the index, and hides them from enumeration; name resolution still finds them.

var (
	_ fulltext.Database            = (*Database)(nil)
	_ fulltext.IndexAlterableTable = (*Table)(nil)
	_ fulltext.Index               = (*Index)(nil)
)

// The keys of an index's fulltext map.
const (
	fulltextConfig      = "config"
	fulltextPosition    = "position"
	fulltextDocCount    = "docCount"
	fulltextGlobalCount = "globalCount"
	fulltextRowCount    = "rowCount"
	fulltextKeyType     = "keyType"
	fulltextKeyName     = "keyName"
	// fulltextKeyColumns lists the key's column IDs, comma-separated.
	fulltextKeyColumns = "keyColumns"
)

// CreateFulltextTableNames implements fulltext.Database, naming the tables as GMS's own backend does.
func (d *Database) CreateFulltextTableNames(ctx *sql.Context, parentTable, parentIndex string) (fulltext.IndexTableNames, error) {
	var prefix string
	err := d.store.inTxn(ctx, false, func(t *txn, c *effects.Context) error {
		for i := 0; ; i++ {
			prefix = strings.ToLower(fmt.Sprintf("%s_%s_%d", parentTable, parentIndex, i))
			taken, err := v2.Open(tablesAddress(d.ref.addr)).Scan(c, []byte(prefix), prefixEnd([]byte(prefix)), 1)
			if err != nil {
				return err
			}
			if len(taken) == 0 {
				return nil
			}
		}
	})
	return fulltext.IndexTableNames{
		Config:      fmt.Sprintf("%s_FTS_CONFIG", parentTable),
		Position:    fmt.Sprintf("%s_FTS_POSITION", prefix),
		DocCount:    fmt.Sprintf("%s_FTS_DOC_COUNT", prefix),
		GlobalCount: fmt.Sprintf("%s_FTS_GLOBAL_COUNT", prefix),
		RowCount:    fmt.Sprintf("%s_FTS_ROW_COUNT", prefix),
	}, err
}

// CreateFulltextIndex implements fulltext.IndexAlterableTable. GMS has created the auxiliary tables already.
func (t *Table) CreateFulltextIndex(ctx *sql.Context, def sql.IndexDef, keys fulltext.KeyColumns, names fulltext.IndexTableNames) error {
	return t.createIndex(ctx, def, func(c *effects.Context, cur *tableDef, d *indexDef) error {
		ids := make([]string, len(keys.Positions))
		for i, p := range keys.Positions {
			ids[i] = cur.columnIDs[p]
		}
		d.fulltext = map[string]string{
			fulltextConfig:      names.Config,
			fulltextPosition:    names.Position,
			fulltextDocCount:    names.DocCount,
			fulltextGlobalCount: names.GlobalCount,
			fulltextRowCount:    names.RowCount,
			fulltextKeyType:     strconv.Itoa(int(keys.Type)),
			fulltextKeyName:     keys.Name,
			fulltextKeyColumns:  strings.Join(ids, ","),
		}
		for _, name := range []string{names.Config, names.Position, names.DocCount, names.GlobalCount, names.RowCount} {
			if err := t.db.hideTable(c, name); err != nil {
				return err
			}
		}
		return nil
	})
}

// hideTable marks a table as an auxiliary table, which enumeration skips.
func (d *Database) hideTable(c *effects.Context, name string) error {
	dir := v2.Open(tablesAddress(d.ref.addr))
	v, found, err := dir.Get(c, []byte(fold(name)))
	if err != nil {
		return err
	}
	if !found {
		return sql.ErrTableNotFound.New(name)
	}
	ref, err := decodeTableRef(v)
	if err != nil || ref.kind == tableKindHidden {
		return err
	}
	node, err := newGraph().GetNode(ref.addr, c, catalog.TableType)
	if err != nil {
		return err
	}
	rec := node.Value()
	rec.SetKind(tableKindHidden).SetVersion(rec.Version() + 1)
	if err := node.EmitGraphNode(c); err != nil {
		return err
	}
	if err := describeWrite(c, ref.addr, updateKind); err != nil {
		return err
	}
	return dir.Put(c, []byte(fold(name)), encodeTableRef(tableKindHidden, ref.addr))
}

// FullTextTableNames implements fulltext.Index.
func (ix *Index) FullTextTableNames(*sql.Context) (fulltext.IndexTableNames, error) {
	if ix.primary() || ix.def.kind != indexKindFulltext {
		return fulltext.IndexTableNames{}, fmt.Errorf("index %s is not a FULLTEXT index", ix.ID())
	}
	f := ix.def.fulltext
	return fulltext.IndexTableNames{Config: f[fulltextConfig], Position: f[fulltextPosition], DocCount: f[fulltextDocCount],
		GlobalCount: f[fulltextGlobalCount], RowCount: f[fulltextRowCount]}, nil
}

// FullTextKeyColumns implements fulltext.Index.
func (ix *Index) FullTextKeyColumns(*sql.Context) (fulltext.KeyColumns, error) {
	if ix.primary() || ix.def.kind != indexKindFulltext {
		return fulltext.KeyColumns{}, fmt.Errorf("index %s is not a FULLTEXT index", ix.ID())
	}
	f := ix.def.fulltext
	typ, err := strconv.Atoi(f[fulltextKeyType])
	if err != nil {
		return fulltext.KeyColumns{}, err
	}
	keys := fulltext.KeyColumns{Name: f[fulltextKeyName], Type: fulltext.KeyType(typ)}
	if ids := f[fulltextKeyColumns]; ids != "" {
		for _, id := range strings.Split(ids, ",") {
			p := -1
			for i, c := range ix.table.def.columnIDs {
				if c == id {
					p = i
				}
			}
			if p < 0 {
				return fulltext.KeyColumns{}, fmt.Errorf("FULLTEXT index %s names an unknown key column", ix.ID())
			}
			keys.Positions = append(keys.Positions, p)
		}
	}
	return keys, nil
}
