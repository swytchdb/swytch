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

package redis

import (
	"context"
	"flag"
	"fmt"
	"log/slog"

	"github.com/swytchdb/engine/beacon"
	"github.com/swytchdb/engine/cluster"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/swytch/redis/shared"
)

// EffectsConfig holds effects-specific configuration for the redis
// CLI. The cluster-shaped fields (passphrase, join, port, advertise)
// are forwarded to beacon.RuntimeConfig; anything redis-specific
// stays here.
type EffectsConfig struct {
	Enabled            bool
	ClusterPassphrase  string
	Cloud              string // Swytch Cloud connection secret; blanked after use
	JoinAddr           string
	ClusterPort        int
	AdvertiseAddr      string
	MemoryLimit        int64
	MemoryLimitPercent float64
	DataDir            string
	ForceStart         bool
	Compress           bool
	Port               int // main Redis port, used to compute default ClusterPort
}

// RegisterEffectsFlags adds effects-specific flags to the flag set.
func RegisterEffectsFlags(fs *flag.FlagSet) *EffectsConfig {
	cfg := &EffectsConfig{}
	fs.StringVar(&cfg.DataDir, "data-dir", "", "Directory for local restart recovery (empty = memory-only; writes sync asynchronously)")
	fs.BoolVar(&cfg.ForceStart, "force-start", false, "attempt recovery of an existing participant after an unclean shutdown (checkpoint may be stale)")
	fs.StringVar(&cfg.ClusterPassphrase, "cluster-passphrase", "", "Shared passphrase for cluster mTLS (generate with: swytch gen-passphrase)")
	fs.StringVar(&cfg.Cloud, "cloud", "", "Swytch Cloud connection secret (generate with: swytch gen-passphrase --cloud); derives cluster identity and discovers peers via cloud, so it replaces --cluster-passphrase and --join")
	fs.StringVar(&cfg.JoinAddr, "join", "", "DNS name to resolve for cluster peer discovery")
	fs.IntVar(&cfg.ClusterPort, "cluster-port", 0, "QUIC port for cluster traffic (default: --port + 1000)")
	fs.StringVar(&cfg.AdvertiseAddr, "cluster-advertise", "", "Address:port this node advertises to peers (default: auto-detect)")
	fs.BoolVar(&cfg.Compress, "compress", false, "Store values compressed inside effects (more resident data per byte of memory, decompression on read); nodes with any setting interoperate")

	return cfg
}

// activeRuntime holds the running cluster runtime for shutdown.
var activeRuntime *beacon.Runtime

// InitializeEffects stands up the effects engine (always) plus the
// cluster runtime (when a passphrase is set). Keeps a package-level
// handle so StopCluster can tear it down. The cluster port defaults
// to --port + 1000 so a stock redis launch gets 7379, matching the
// previous implicit convention.
func InitializeEffects(cfg *EffectsConfig) error {
	cfg.Enabled = true

	if cfg.Cloud != "" && (cfg.ClusterPassphrase != "" || cfg.JoinAddr != "") {
		return fmt.Errorf("--cloud is exclusive with --cluster-passphrase and --join: the connection secret derives the cluster identity and peers are discovered via cloud")
	}

	clusterPort := cfg.ClusterPort
	if clusterPort == 0 && (cfg.ClusterPassphrase != "" || cfg.Cloud != "") {
		clusterPort = cfg.Port + 1000
	}

	if cfg.ClusterPassphrase == "" && cfg.JoinAddr != "" {
		return fmt.Errorf("--join requires --cluster-passphrase")
	}

	rt, err := beacon.NewRuntime(context.Background(), beacon.RuntimeConfig{
		MemoryLimit:        cfg.MemoryLimit,
		MemoryLimitPercent: cfg.MemoryLimitPercent,
		DataDir:            cfg.DataDir,
		ForceStart:         cfg.ForceStart,
		ClusterPassphrase:  cfg.ClusterPassphrase,
		ConnectionSecret:   cfg.Cloud,
		JoinAddr:           cfg.JoinAddr,
		ClusterPort:        clusterPort,
		AdvertiseAddr:      cfg.AdvertiseAddr,
		CompressValues:     cfg.Compress,
	})
	cfg.Cloud = "" // derive-and-drop: the runtime has its keys, nothing retains the master

	if err != nil {
		return fmt.Errorf("start cluster runtime: %w", err)
	}

	activeRuntime = rt

	// Expose the engine's NodeID via the shared globals so legacy
	// callers that reach through shared.GetNodeID() still work.
	shared.InitEffectsGlobals(rt.Engine.NodeID())

	return nil
}

// GetActiveEngine returns the running effects engine (nil before
// InitializeEffects).
func GetActiveEngine() *effects.Engine {
	if activeRuntime == nil {
		return nil
	}

	return activeRuntime.Engine
}

// effectiveMemoryLimit returns the byte budget the effects engine enforces.
// beacon.ParseMemoryLimit yields zero bytes for a percentage spec and the
// engine resolves the fraction against available memory once at startup, so
// its MemoryTarget is authoritative for reporting. Without an engine (before
// InitializeEffects) the configured absolute value is returned.
func effectiveMemoryLimit(configured int64, engine *effects.Engine) int64 {
	if engine == nil {
		return configured
	}

	return engine.MemoryTarget()
}

// InitializeCluster wires redis-specific hooks onto the cluster
// runtime: subscription notifications (engine key events → pg wire
// clients) and command forwarding (PeerManager → Handler). Must be
// called after InitializeEffects and NewServer.
func InitializeCluster(cfg *EffectsConfig, handler shared.CommandHandler) error {
	if activeRuntime == nil {
		return fmt.Errorf("InitializeCluster called before InitializeEffects")
	}

	engine := activeRuntime.Engine

	h, ok := handler.(*Handler)
	if !ok {
		return fmt.Errorf("effects handler must be the standard redis Handler")
	}

	h.engine = engine

	// Wire notification callbacks from effects engine to subscription
	// manager. Chain so the beacon membership watcher (installed by
	// the runtime) continues to fire.
	subs := h.dbManager.Subscriptions
	origAdded := engine.OnKeyDataAdded
	engine.OnKeyDataAdded = func(key string) {
		if origAdded != nil {
			origAdded(key)
		}

		subs.Notify([]byte(key))
	}
	origDeleted := engine.OnKeyDeleted
	engine.OnKeyDeleted = func(key string) {
		if origDeleted != nil {
			origDeleted(key)
		}

		subs.NotifyAllWaiters([]byte(key))
	}

	// Serialization-mode forwarding needs the handler to execute
	// forwarded commands locally.
	activeRuntime.SetForwardHandler(h)

	// Cross-cluster pub/sub: no-op in standalone (no PeerManager).
	if pm := activeRuntime.PeerManager; pm != nil && h.pubsubManager != nil {
		router := cluster.NewPubSubRouter(
			engine.NodeID(),
			pm,
			h.pubsubManager,
		)
		engine.OnPubSubMessage = router.HandleInboundMessage
		engine.OnEphemeralSubscribe = router.HandleEphemeralSubscribe
		pm.SetPeerLifecycleHooks(router.OnPeerAdded, func(id cluster.NodeId) {
			router.OnPeerRemoved(id)
			engine.DropPeer(id)
		})
		shared.SetPubSubClusterRouter(router)
	}

	if cfg.ClusterPassphrase == "" {
		slog.Debug("no cluster passphrase, running in single-node mode")

		return nil
	}

	slog.Info("cluster initialized",
		"node_id", engine.NodeID(),
		"join", cfg.JoinAddr,
	)

	return nil
}

// StopCluster gracefully shuts down the cluster runtime (beacon, peer
// manager, engine). Safe to call multiple times.
func StopCluster() {
	if activeRuntime == nil {
		return
	}
	// Drop the cluster pub/sub router before we tear down the runtime
	// it points at — otherwise any in-flight Publish/Subscribe would
	// reach a dead PeerManager via stale pointers.
	shared.SetPubSubClusterRouter(nil)

	if err := activeRuntime.Stop(); err != nil {
		slog.Error("cluster runtime shutdown", "error", err)
	}

	activeRuntime = nil
}

// PrintEffectsConfig prints effects configuration to stdout.
func PrintEffectsConfig(cfg *EffectsConfig) {
	if cfg.DataDir != "" {
		fmt.Printf("  Data directory: %s\n", cfg.DataDir)
	}

	if cfg.Enabled && activeRuntime != nil {
		fmt.Printf("  Effects engine: node %d\n", activeRuntime.Engine.NodeID())
	}

	if cfg.ClusterPassphrase != "" {
		fmt.Printf("  Cluster mTLS: passphrase-derived\n")
	}

	if cfg.JoinAddr != "" {
		fmt.Printf("  Cluster join: %s\n", cfg.JoinAddr)
	}

	if activeRuntime != nil && activeRuntime.CloudSync != nil {
		fmt.Printf("  Cloud durability: %s\n", cluster.CloudEndpoint)
	}
}

// EffectsUsage returns the usage string for effects flags.
func EffectsUsage() string {
	return `
Local durability:
  --data-dir=<path>            Directory for local restart recovery (default: memory-only;
                                writes sync asynchronously)
  --force-start                Attempt recovery after an unclean shutdown (checkpoint may be stale)

Cluster options:
  --cluster-passphrase=<pass>   Shared passphrase for cluster mTLS (generate with: swytch gen-passphrase)
  --cloud=<secret>              Swytch Cloud connection secret (generate with: swytch gen-passphrase --cloud);
                                replaces --cluster-passphrase and --join
  --join=<dns-name>             DNS name to resolve for cluster peer discovery
  --cluster-port=<num>          QUIC port for cluster traffic (default: --port + 1000)
  --cluster-advertise=<addr>    Address:port this node advertises to peers (default: auto-detect)
`
}
