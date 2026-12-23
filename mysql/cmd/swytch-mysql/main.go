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

// Command swytch-mysql serves MySQL over a standalone or clustered engine.
// Accounts are local to the node. Cluster members share the SQL catalog.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/swytchdb/engine/beacon"
	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/tracing"

	"github.com/swytchdb/swytch/mysql"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	password := os.Getenv("SWYTCH_MYSQL_ROOT_PASSWORD")
	passphrase := os.Getenv("SWYTCH_CLUSTER_PASSPHRASE")
	if password == "" && passphrase == "" {
		password = "jet"
	}
	flag.StringVar(&password, "root-password", password, "password of root@'%' (defaults to SWYTCH_MYSQL_ROOT_PASSWORD)")
	var cfg beacon.RuntimeConfig
	cfg.ClusterPassphrase = passphrase
	flag.StringVar(&cfg.JoinAddr, "join", "", "cluster seed host or address (requires SWYTCH_CLUSTER_PASSPHRASE)")
	flag.IntVar(&cfg.ClusterPort, "cluster-port", 7380, "QUIC cluster port")
	flag.StringVar(&cfg.AdvertiseAddr, "advertise-addr", "", "address advertised to peers (host:port)")
	flag.StringVar(&cfg.DataDir, "data-dir", "", "engine disk tier directory")
	flag.BoolVar(&cfg.ForceStart, "force-start", false, "attempt recovery of an existing participant after an unclean shutdown (checkpoint may be stale)")
	memoryLimitMB := flag.Int64("memory-limit-mb", 0, "resident cache budget of the engine in MiB; 0 is unbounded")
	pprofAddr := flag.String("pprof", "", "serve net/http/pprof on this address (development only)")
	endpoint := flag.String("otel-endpoint", "", "OTLP HTTP trace collector (host:port); empty disables tracing")
	insecure := flag.Bool("otel-insecure", false, "use HTTP instead of HTTPS for OTLP")
	duration := flag.Duration("otel-duration", 0, "stop tracing after this interval (zero traces until shutdown)")
	flag.Parse()
	if flag.NArg() != 1 {
		return fmt.Errorf("usage: swytch-mysql [flags] <listen address>")
	}
	if cfg.JoinAddr != "" && passphrase == "" {
		return fmt.Errorf("-join requires SWYTCH_CLUSTER_PASSPHRASE")
	}
	if password == "" {
		return fmt.Errorf("set SWYTCH_MYSQL_ROOT_PASSWORD")
	}
	if *pprofAddr != "" {
		go func() { log.Print(http.ListenAndServe(*pprofAddr, nil)) }()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg.MemoryLimit = *memoryLimitMB << 20
	cluster.Version = "1.8.0"
	rt, err := beacon.NewRuntime(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, rt.Stop())
	}()
	// Stop signal-driven syncs before closing the engine.
	var syncStorage func() error
	if cfg.DataDir != "" {
		syncStorage = rt.Engine.SyncStorage
	}
	stopSignals := watchSignals(ctx, syncStorage)
	defer stopSignals()
	if *endpoint != "" {
		shutdown := tracing.Init(ctx, tracing.Config{Endpoint: *endpoint, Insecure: *insecure, ServiceName: "swytch-mysql", NodeID: uint64(rt.Engine.NodeID())})
		stopTracing := func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := shutdown(ctx); err != nil {
				log.Printf("stop tracing: %v", err)
			}
		}
		if *duration > 0 {
			timer := time.AfterFunc(*duration, stopTracing)
			defer timer.Stop()
		}
		defer stopTracing()
	}
	store := mysql.NewStore(rt.Engine)
	// A failed discovery can fall back to solo mode. Only a seed may
	// initialize a new catalog; a joiner must never mint a second root.
	if cfg.JoinAddr == "" || cfg.JoinAddr == cfg.AdvertiseAddr {
		if err := store.Bootstrap(); err != nil {
			return err
		}
	} else if len(rt.Beacon.Members()) < 2 {
		return fmt.Errorf("no cluster peer found through %s", cfg.JoinAddr)
	}
	sqlEngine, vars := mysql.NewSQLEngine(store)
	defer func() {
		err = errors.Join(err, sqlEngine.Close())
	}()
	if err := vars.System.AssignValues(sql.NewContextWithVariables(ctx, vars), map[string]any{"secure_file_priv": "/nonexistent/swytch-mysql"}); err != nil {
		return err
	}
	mdb := sqlEngine.Analyzer.Catalog.MySQLDb
	mdb.SetPersister(&mysql_db.NoopPersister{})
	ed := mdb.Editor()
	mdb.AddSuperUser(ed, "root", "%", password)
	ed.Close()
	server, err := mysql.NewServer(store, sqlEngine, vars, flag.Arg(0))
	if err != nil {
		return err
	}
	defer store.Quiesce()
	done := make(chan error, 1)
	go func() { done <- server.Start() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		if err := server.Close(); err != nil {
			return err
		}
		return <-done
	}
}
