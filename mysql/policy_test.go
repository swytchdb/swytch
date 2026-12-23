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
	"sync/atomic"
	"testing"

	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
)

func TestTableEnumerationObservations(t *testing.T) {
	a, _ := setupTwo(t, "CREATE TABLE one (id INT PRIMARY KEY)", "CREATE TABLE two (id INT PRIMARY KEY)")
	var observations atomic.Int64
	a.s.store.engine.SetOnLocalEffect(func(_ effects.Tip, eff *pb.Effect) {
		if eff.GetObservation() != nil {
			observations.Add(1)
		}
	})
	defer a.s.store.engine.SetOnLocalEffect(nil)
	for _, level := range []string{"REPEATABLE-READ", "SERIALIZABLE"} {
		a.exec("SET SESSION transaction_isolation = '" + level + "'")
		observations.Store(0)
		a.exec("BEGIN")
		a.expect("SHOW TABLES", "[one]", "[two]")
		a.exec("COMMIT")
		got := observations.Load()
		if level == "REPEATABLE-READ" && got != 0 || level == "SERIALIZABLE" && got < 2 {
			t.Errorf("%s emitted %d observations for SHOW TABLES", level, got)
		}
	}
}

func TestRepeatableReadObservationPolicy(t *testing.T) {
	for _, tag := range []string{tagTableSchemaWrite, tagRowWrite, tagRowLocate, tagUniqueCheck, tagForeignKeyCheck} {
		if !PolicyRepeatableRead.Observe(tag) {
			t.Errorf("missing observation for %s", tag)
		}
	}
	for _, tag := range []string{tagTableList, tagDefinitionLookup, tagDefinitionList, tagTableSchemaRead, tagDatabaseRecord, tagRowScan, tagRowLookup, "unknown"} {
		if PolicyRepeatableRead.Observe(tag) || !PolicySerializable.Observe(tag) {
			t.Errorf("wrong observation policy for %s", tag)
		}
	}
}
