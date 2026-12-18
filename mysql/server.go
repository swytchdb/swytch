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
	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/go-mysql-server/sql/variables"
)

// NewSQLEngine returns a GMS engine over store, and the engine variables its sessions use.
func NewSQLEngine(store *Store) (*sqle.Engine, *sql.EngineVariables) {
	vars := variables.NewEngineVariables()
	engine := sqle.New(analyzer.NewDefault(NewProvider(store)), &sqle.Config{EngineVariables: vars})
	return engine, vars
}

// NewServer returns a MySQL server over engine, listening on addr.
func NewServer(store *Store, engine *sqle.Engine, vars *sql.EngineVariables, addr string) (*server.Server, error) {
	return server.NewServerWithHandler(server.Config{Protocol: "tcp", Address: addr}, engine, sql.ContextFactoryWithVariables(vars), NewSessionBuilder(store, vars), nil, withRetries)
}
