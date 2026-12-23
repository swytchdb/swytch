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
	"strings"
)

// MVCCPolicy is the lifetime of a transaction's read view.
type MVCCPolicy uint8

const (
	// MVCCAlways reads every statement of a transaction from one view, pinned when the transaction starts.
	MVCCAlways MVCCPolicy = iota
	// MVCCNever pins no view.
	MVCCNever
	// MVCCPerStatement pins a view for each statement, which still sees the transaction's own pending writes.
	MVCCPerStatement
)

// IsolationPolicy decides, for each semantic read, whether it emits a transactional observation, and how long the
// transaction's read view lasts. Policies are static: a session selects one, and nothing changes it while it runs.
type IsolationPolicy struct {
	Name string
	// Observations lists the read sites to certify. A nil map observes every site.
	Observations map[string]bool
	MVCC         MVCCPolicy
}

// Observe reports whether the read site tag emits a transactional observation under this policy.
func (p IsolationPolicy) Observe(tag string) bool {
	return p.Observations == nil || p.Observations[tag]
}

// The read sites of the storage adapter. Every semantic read has its own tag, even where two sites call the same
// storage function, so that a policy can treat them differently.
const (
	// tagDatabaseLookup is resolving a database name.
	tagDatabaseLookup = "database.lookup"
	// tagDatabaseList is enumerating databases.
	tagDatabaseList = "database.list"
	// tagDatabaseRecord is reading a database's definition.
	tagDatabaseRecord = "database.record"
	// tagTableLookup is resolving a table name in a database.
	tagTableLookup = "table.lookup"
	// tagTableList is enumerating the tables of a database.
	tagTableList = "table.list"
	// tagTableSchemaRead is reading a table's definition to read its rows.
	tagTableSchemaRead = "table.schema.read"
	// tagTableSchemaWrite is reading a table's definition to write its rows and indexes. Every index write is
	// derived from it, so a concurrent change to the definition must conflict with the writer.
	tagTableSchemaWrite = "table.schema.write"
	// tagRowScan is reading the rows of a table scan.
	tagRowScan = "row.scan"
	// tagRowLookup is reading the rows an index lookup found.
	tagRowLookup = "row.lookup"
	// tagRowWrite is reading a row that is about to be updated or deleted.
	tagRowWrite = "row.write"
	// tagPrimaryScan is the interval of a table scan over the primary access path.
	tagPrimaryScan = "primary.scan"
	// tagIndexRange is the interval of an index lookup.
	tagIndexRange = "index.range"
	// tagUniqueCheck is checking that a unique key is free. It enforces a constraint.
	tagUniqueCheck = "unique.check"
	// tagRowLocate is finding the stored row that a statement names by value.
	tagRowLocate = "row.locate"
	// tagForeignKeyCheck protects the foreign key definitions used for constraint enforcement.
	tagForeignKeyCheck = "foreign_key.check"
	// tagDefinitionList is enumerating stored definitions (views, triggers, routines, events).
	tagDefinitionList = "definition.list"
	// tagDefinitionLookup is resolving a stored definition by name.
	tagDefinitionLookup = "definition.lookup"
)

// These policies govern SQL observations. B+ tree predicates are independent.
var (
	PolicySerializable = IsolationPolicy{Name: "SERIALIZABLE", MVCC: MVCCAlways}
	// PolicyRepeatableRead is MySQL's default level.
	PolicyRepeatableRead = IsolationPolicy{
		Name: "REPEATABLE-READ", MVCC: MVCCAlways,
		// Ordinary reads use the pinned view. Keep explicit observations for
		// writes, constraint checks, and definitions used to enforce them.
		Observations: map[string]bool{
			tagTableSchemaWrite: true,
			tagRowWrite:         true,
			tagRowLocate:        true,
			tagUniqueCheck:      true,
			tagForeignKeyCheck:  true,
		},
	}
	PolicyReadCommitted   = IsolationPolicy{Name: "READ-COMMITTED", MVCC: MVCCPerStatement}
	PolicyReadUncommitted = IsolationPolicy{Name: "READ-UNCOMMITTED", MVCC: MVCCNever}
)

var policies = map[string]IsolationPolicy{
	PolicySerializable.Name:    PolicySerializable,
	PolicyRepeatableRead.Name:  PolicyRepeatableRead,
	PolicyReadCommitted.Name:   PolicyReadCommitted,
	PolicyReadUncommitted.Name: PolicyReadUncommitted,
}

// policyForLevel returns the policy of a MySQL transaction_isolation value.
func policyForLevel(level string) (IsolationPolicy, error) {
	p, ok := policies[strings.ToUpper(strings.ReplaceAll(level, " ", "-"))]
	if !ok {
		return IsolationPolicy{}, fmt.Errorf("unknown transaction isolation level %q", level)
	}
	return p, nil
}
