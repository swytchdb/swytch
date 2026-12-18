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
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/swytchdb/engine/keytrie"
)

// Every SQL object lives at an internal address, which no Redis key can name. Addresses are derived from immutable
// object identities, never from names, so renaming an object moves no data and dropping one leaves nothing a later
// object of the same name could reach.

// rootAddress owns every SQL object.
var rootAddress = keytrie.InternalKey("__swytch_mysql", "")

func at(owner, path string) string { return keytrie.InternalKey(owner, path) }

// wireKey is the externally visible form of an address, which effects carry alongside the address itself.
func wireKey(addr string) string { return keytrie.WireKey(addr) }

// databasesAddress is the directory of databases: folded name -> database address.
var databasesAddress = at(rootAddress, "databases")

// privilegesAddress holds GMS's serialized users and grants.
var privilegesAddress = at(rootAddress, "privileges")

func databaseAddress(id string) string { return at(rootAddress, "db/"+id) }

// Directories of a database, each mapping a folded name to an object.
func tablesAddress(db string) string     { return at(db, "tables") }
func viewsAddress(db string) string      { return at(db, "views") }
func triggersAddress(db string) string   { return at(db, "triggers") }
func proceduresAddress(db string) string { return at(db, "procedures") }
func functionsAddress(db string) string  { return at(db, "functions") }
func eventsAddress(db string) string     { return at(db, "events") }

func definitionAddress(db, id string) string { return at(db, "def/"+id) }

// foreignKeysAddress is a database's directory of foreign keys, by folded name.
func foreignKeysAddress(db string) string { return at(db, "fks") }

func foreignKeyAddress(db, id string) string { return at(db, "fk/"+id) }

func tableAddress(id string) string { return at(rootAddress, "t/"+id) }

// primaryAddress is a table's primary access path: encoded primary key (or row identity) -> row address.
func primaryAddress(table string) string { return at(table, "pk") }

// indexAddress is a secondary index: encoded index key (with the row identity, if not unique) -> row address.
func indexAddress(table, index string) string { return at(table, "ix/"+index) }

// contentAddress indexes a keyless table's rows by value, to find the row that GMS names by value.
func contentAddress(table string) string { return at(table, "content") }

func rowAddress(table string, rowID []byte) string { return at(table, "r/"+string(rowID)) }

// sequenceAddress is a table's AUTO_INCREMENT counter.
func sequenceAddress(table string) string { return at(table, "seq") }

// fold is the case folding of database, table and other object names. GMS resolves names case-insensitively.
func fold(name string) string { return strings.ToLower(name) }

// newID returns a random object identity.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

const rowIDSize = 20

func rowIDOf(def *tableDef, addr string) ([]byte, error) {
	owner, path, ok := keytrie.SplitInternalKey(addr)
	id, row := strings.CutPrefix(path, "r/")
	if !ok || owner != def.addr || !row || len(id) != rowIDSize {
		return nil, fmt.Errorf("table %s: invalid row address", def.name)
	}
	return []byte(id), nil
}

var lastRowTime atomic.Int64

// rowIDs allocates row identities without coordination: the time, the node and a per-process sequence. Identities
// from one node increase, so a keyless table scans in the order its rows were inserted on each node.
type rowIDs struct {
	node uint64
	seq  atomic.Uint32
}

func (r *rowIDs) next() []byte {
	now := time.Now().UnixNano()
	for {
		last := lastRowTime.Load()
		if now <= last {
			now = last + 1
		}
		if lastRowTime.CompareAndSwap(last, now) {
			break
		}
	}
	id := make([]byte, rowIDSize)
	binary.BigEndian.PutUint64(id[0:8], uint64(now))
	binary.BigEndian.PutUint64(id[8:16], r.node)
	binary.BigEndian.PutUint32(id[16:20], r.seq.Add(1))
	return id
}
