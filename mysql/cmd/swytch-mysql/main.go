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

// Command swytch-mysql serves the MySQL protocol over a single standalone engine, for development and conformance
// runs. Accounts are kept in memory, with the superuser root@'%' (password from -root-password).
//
// Usage: swytch-mysql [-root-password jet] <listen address>
package main

import (
	"flag"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"

	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/swytchdb/engine/effects"

	"github.com/swytchdb/swytch/mysql"
)

func main() {
	rootPassword := flag.String("root-password", "jet", "password of root@'%'")
	pprofAddr := flag.String("pprof", "", "serve net/http/pprof on this address (development only)")
	flag.Parse()
	if *pprofAddr != "" {
		go func() { fmt.Fprintln(os.Stderr, http.ListenAndServe(*pprofAddr, nil)) }()
	}
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: swytch-mysql [-root-password password] <listen address>")
		os.Exit(2)
	}
	engine := effects.NewEngine(effects.EngineConfig{DefaultMode: effects.SafeMode, BuildVersion: "1.8.0"})
	defer engine.Close()
	store := mysql.NewStore(engine)
	if err := store.Bootstrap(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	sqlEngine, vars := mysql.NewSQLEngine(store)
	mdb := sqlEngine.Analyzer.Catalog.MySQLDb
	mdb.SetPersister(&mysql_db.NoopPersister{})
	ed := mdb.Editor()
	mdb.AddSuperUser(ed, "root", "%", *rootPassword)
	ed.Close()
	server, err := mysql.NewServer(store, sqlEngine, vars, flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := server.Start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
