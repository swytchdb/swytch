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
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/swytchdb/engine/beacon"
	"github.com/swytchdb/engine/cache"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/engine/effects"
	"github.com/swytchdb/swytch/redis/pubsub"
	"github.com/swytchdb/swytch/redis/scripting"
	"github.com/swytchdb/swytch/redis/shared"
	"github.com/swytchdb/swytch/tracing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	_ "github.com/swytchdb/swytch/redis/bitmap"   // Register bitmap module commands via init()
	_ "github.com/swytchdb/swytch/redis/geo"      // Register geo module commands via init()
	_ "github.com/swytchdb/swytch/redis/hash"     // Register hash module commands via init()
	_ "github.com/swytchdb/swytch/redis/hll"      // Register hll module commands via init()
	_ "github.com/swytchdb/swytch/redis/json"     // Register RedisJSON module commands via init()
	_ "github.com/swytchdb/swytch/redis/list"     // Register list module commands via init()
	_ "github.com/swytchdb/swytch/redis/register" // Register REGISTER.* module commands via init()
	_ "github.com/swytchdb/swytch/redis/set"      // Register set module commands via init()
	_ "github.com/swytchdb/swytch/redis/str"      // Register string/key/expiry module commands via init()
	_ "github.com/swytchdb/swytch/redis/stream"   // Register stream module commands via init()
	_ "github.com/swytchdb/swytch/redis/zset"     // Register zset module commands via init()
)

// HandlerConfig contains configuration for the handler
type HandlerConfig struct {
	Password     string // Deprecated: use ACLFile instead
	RequireAuth  bool   // Deprecated: use ACLFile instead
	ACLFile      string // Path to ACL file for user authentication
	DebugLogging bool
	SSI          bool // Return immediate results inside MULTI using an engine snapshot
	// Engine, if set, enables effects-based data access for migrated modules
	Engine *effects.Engine
}

// DefaultHandlerConfig returns a default configuration
func DefaultHandlerConfig() HandlerConfig {
	return HandlerConfig{}
}

// Handler processes Redis commands using CloxCache as the backend
type Handler struct {
	cmds shared.Registry // Command dispatch table

	dbManager *shared.DatabaseManager

	// Authentication
	password    string      // Deprecated: use aclManager
	requireAuth bool        // Deprecated: use aclManager
	aclManager  *ACLManager // ACL manager for user authentication and permissions

	// Stats tracks server-wide statistics
	stats *shared.Stats

	// Logger for debug logging
	logger *Logger

	// protoMaxBulkLen is the maximum size of a bulk string (default 512MB)
	protoMaxBulkLen int64

	// clientRegistry tracks all active connections for CLIENT LIST
	clientRegistry *ClientRegistry

	// scriptEngine holds the scripting subsystem
	scriptEngine *scripting.Engine

	// engine is the effects engine for migrated modules (nil if not configured)
	engine *effects.Engine
	ssi    bool

	pubsubManager *pubsub.Manager
}

// NewHandler creates a new Redis command handler
func NewHandler(cfg HandlerConfig) *Handler {
	dbManager := shared.NewDatabaseManager()

	aclMgr := NewACLManager()

	// Configure ACL based on config
	if cfg.ACLFile != "" {
		// Load ACL from file
		if err := aclMgr.LoadFromFile(cfg.ACLFile); err != nil {
			// If file doesn't exist, that's OK - we'll use defaults
			// and the file will be created on ACL SAVE
			aclMgr.aclFile = cfg.ACLFile
		}
	} else if cfg.Password != "" {
		// Legacy mode: configure default user with password
		defaultUser := aclMgr.GetUser(defaultUsername)
		if defaultUser != nil {
			hash, err := HashPassword(cfg.Password)
			if err != nil {
				// Log error but continue - server can still run, just without password auth
				// In practice, bcrypt failures are extremely rare (only on entropy exhaustion)
				panic(fmt.Sprintf("failed to hash password for default user: %v", err))
			}

			defaultUser.NoPass = false
			defaultUser.PasswordHashes = [][]byte{hash}
		}
	}

	h := &Handler{
		dbManager:       dbManager,
		password:        cfg.Password,
		requireAuth:     cfg.RequireAuth || cfg.Password != "" || cfg.ACLFile != "",
		aclManager:      aclMgr,
		logger:          NewLogger(cfg.DebugLogging),
		protoMaxBulkLen: 512 * 1024 * 1024,        // defaultProtoMaxBulkLen
		scriptEngine:    scripting.NewEngine(nil), // executor set below after h is created
		engine:          cfg.Engine,
		ssi:             cfg.SSI,
	}

	// Set up the pub/sub broker via shared accessor
	h.pubsubManager = pubsub.NewManager()
	shared.SetPubSubBroker(h.pubsubManager)

	// Now set the executor that closes over h
	h.scriptEngine.SetExecutor(h.ExecuteInto)
	shared.SetScriptingEngine(h.scriptEngine)

	// Set package-level shared vars for module access
	shared.SetServerStats(h.stats)
	shared.SetProtoMaxBulkLen(h.protoMaxBulkLen)

	// Build command dispatch table
	h.initRegistry()

	// Wire effects engine notification callbacks for blocking command wake-up
	subs := dbManager.Subscriptions

	if cfg.Engine != nil {
		cfg.Engine.OnKeyDataAdded = func(key string) {
			subs.Notify([]byte(key))
		}
		cfg.Engine.OnKeyDeleted = func(key string) {
			subs.NotifyAllWaiters([]byte(key))
		}
	}

	return h
}

// Close releases resources used by the handler
func (h *Handler) Close() {
	if h.scriptEngine != nil {
		h.scriptEngine.Close()
		shared.ClearScriptingEngine()
	}
}

// SetStats sets the shared stats tracker
func (h *Handler) SetStats(stats *shared.Stats) {
	h.stats = stats
	shared.SetServerStats(stats)
}

// SetClientRegistry sets the client registry for CLIENT LIST support
func (h *Handler) SetClientRegistry(registry *ClientRegistry) {
	h.clientRegistry = registry
}

// GetDatabaseManager returns the database manager for cluster handler setup.
func (h *Handler) GetDatabaseManager() *shared.DatabaseManager {
	return h.dbManager
}

// GetAdaptiveStats returns adaptive cache statistics. The eviction policy lives
// on the engine's critbit index as a single domain, so this reports one entry
// (ShardID 0) carrying the full internal state of the adaptive-k loop.
func (h *Handler) GetAdaptiveStats() []cache.AdaptiveStats {
	if h.engine == nil {
		return nil
	}

	s := h.engine.EvictStats()

	return []cache.AdaptiveStats{{
		ShardID:            0,
		K:                  s.K,
		GraduationRate:     s.GraduationRate,
		EvictedUnprotected: s.EvictedUnprotected,
		EvictedProtected:   s.EvictedProtected,
		ReachedProtected:   s.ReachedProtected,
		LearnedRateLow:     s.RateLow,
		LearnedRateHigh:    s.RateHigh,
		WindowHitRate:      s.WindowHitRate,
		GhostCount:         s.GhostCount,
	}}
}

// GetCacheBytes returns the bytes resident in the engine's vertex pool.
func (h *Handler) GetCacheBytes() int64 {
	if h.engine == nil {
		return 0
	}

	return h.engine.EffectCache().Bytes()
}

const systemKeyPrefix = "__swytch:"

func isSystemKey(key string) bool {
	return strings.HasPrefix(key, systemKeyPrefix)
}

// Safety policies are editable. Membership maintenance removes individual hash fields.
func protectedWriteKey(cmd shared.CommandType, keys []string) string {
	for _, key := range keys {
		if !isSystemKey(key) || key == effects.ClusterSafetyKey || key == effects.KeySafetyKey {
			continue
		}
		if key == beacon.MembershipKey && cmd == shared.CmdHDel {
			continue
		}
		return key
	}
	return ""
}

// GetItemCount returns the number of keys resident in the index — the set
// eviction operates on. Distinct from GetVertexCount: a key's chain holds one
// or more effects in the vertex pool.
func (h *Handler) GetItemCount() int {
	if h.engine == nil {
		return 0
	}

	return int(h.engine.KeyCount())
}

// GetArenaBytes returns the critbit index's slot-array footprint (trie
// skeleton), distinct from GetCacheBytes (vertex pool effect bytes).
func (h *Handler) GetArenaBytes() int64 {
	if h.engine == nil {
		return 0
	}

	return h.engine.ArenaBytes()
}

// GetVertexCount returns the number of effects resident in the vertex pool.
func (h *Handler) GetVertexCount() int {
	if h.engine == nil {
		return 0
	}

	return h.engine.VertexCount()
}

// GetReleaseQueueDepth returns the number of cold-evicted keys whose deferred
// ref-release walk has not yet run.
func (h *Handler) GetReleaseQueueDepth() int {
	if h.engine == nil {
		return 0
	}

	return h.engine.ReleaseQueueDepth()
}

// GetCacheEvictions returns the number of keys evicted under memory pressure by
// the index's bounded sweep (the real "evicted_keys"), not reclaim churn.
func (h *Handler) GetCacheEvictions() uint64 {
	if h.engine == nil {
		return 0
	}

	return h.engine.EffectCache().ColdEvictions()
}

// GetVerticesReclaimed returns the number of vertices freed by reclaimUnreferenced
// (below-LCA history and orphans) — storage churn distinct from cache eviction.
func (h *Handler) GetVerticesReclaimed() uint64 {
	if h.engine == nil {
		return 0
	}

	return h.engine.EffectCache().Reclaimed()
}

// RequiresAuth returns true if authentication is required
func (h *Handler) RequiresAuth() bool {
	return h.aclManager.RequiresAuth()
}

// DebugEnabled returns true if debug logging is enabled
func (h *Handler) DebugEnabled() bool {
	return h.logger.IsDebug()
}

// ExecuteInto processes a command and writes the response to the writer
func (h *Handler) ExecuteInto(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	ctx := conn.Ctx

	if tracing.Enabled() {
		spanAttrs := []trace.SpanStartOption{
			trace.WithAttributes(attribute.String("redis.command", cmd.Type.String())),
		}
		if len(cmd.Args) > 0 {
			spanAttrs = append(spanAttrs, trace.WithAttributes(attribute.String("redis.key", string(cmd.Args[0]))))
		}

		var span trace.Span

		ctx, span = tracing.Tracer().Start(conn.Ctx, "redis.command", spanAttrs...)
		defer span.End()
	}

	if conn.EffectsCtx != nil {
		conn.EffectsCtx.SetTraceCtx(ctx)
	}

	if conn.ReadOnlyCtx != nil {
		conn.ReadOnlyCtx.SetTraceCtx(ctx)
	}

	// Log command if debug mode is enabled
	h.logger.LogCommand(cmd, conn.RemoteAddr)

	// Log response when done
	defer h.logger.LogResponse(conn.RemoteAddr, w.Buffer())

	// Buffer the response so it only becomes visible after effects are flushed.
	// This prevents clients from seeing stale state when racing against chained
	// notifications (e.g. Circular BRPOPLPUSH).
	origBuf := w.Buffer()
	tmpBuf := w.Scratch()

	w.Reset(tmpBuf)
	defer func() {
		origBuf.Write(tmpBuf.Bytes())
		w.Reset(origBuf)
	}()

	// Track command stats
	cmdStart := time.Now()

	w.ResetErrorFlag()

	defer func() {
		if h.stats != nil && cmd.Type != shared.CmdUnknown {
			usec := uint64(time.Since(cmdStart).Microseconds())
			h.stats.RecordCommand(cmd.Type, usec, w.WroteError())
		}
	}()

	entry := h.cmds.Lookup(cmd.Type)

	// Check authentication — NoAuth commands bypass this check
	if conn.User == nil {
		noAuth := entry != nil && entry.Flags&shared.FlagNoAuth != 0
		if !noAuth {
			if defaultUser, ok := h.aclManager.AuthenticateDefault(); ok {
				conn.User = defaultUser
				conn.Username = defaultUser.Name
			} else {
				w.WriteNoAuth()

				return
			}
		}
	}

	// Check ACL command permission (skip for AUTH and QUIT)
	if conn.User != nil && cmd.Type != shared.CmdAuth && cmd.Type != shared.CmdQuit {
		if err := h.aclManager.CheckCommand(conn.User, cmd.Type); err != nil {
			if conn.SSITransaction {
				conn.TxnAborted = true
			}

			h.aclManager.LogDenied("command", "toplevel", cmd.Type.String(), conn.Username, conn.RemoteAddr)
			w.WriteError(fmt.Sprintf("NOPERM this user has no permissions to run the '%s' command", cmd.Type.String()))

			return
		}
	}

	// In pub/sub mode (RESP2 only), only allow specific commands
	if conn.InPubSubMode() && conn.Protocol != shared.RESP3 {
		allowed := entry != nil && entry.Flags&shared.FlagPubSub != 0
		if !allowed {
			w.WriteError("ERR only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT are allowed in this context")

			return
		}
	}

	// Check if a script is running and has timed out (BUSY state)
	if h.scriptEngine.IsScriptTimedOut() {
		allowed := false
		// Only the recovery and transaction commands below bypass BUSY.
		//exhaustive:ignore
		switch cmd.Type {
		case shared.CmdScript, shared.CmdFunction:
			allowed = len(cmd.Args) > 0 && string(shared.ToUpper(cmd.Args[0])) == "KILL"
		case shared.CmdShutdown:
			// SHUTDOWN is always allowed
			allowed = true
		case shared.CmdMulti, shared.CmdExec, shared.CmdDiscard:
			// Transaction commands are allowed through
			allowed = true
		}

		if !allowed {
			w.WriteError("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")

			if conn.InTransaction {
				conn.TxnAborted = true
			}

			return
		}
	}

	db := h.dbManager.DB()

	// Populate effects engine fields if available (must happen before dispatch and queueing).
	// Read-only, non-transactional commands use the read-only context so a
	// read-miss can be answered from the cluster key filters without
	// subscribing. Everything else (writes, and any command inside MULTI,
	// where SSI reads must subscribe) uses the full write context.
	if h.engine != nil && conn.EffectsCtx != nil {
		cmd.Runtime = h.engine
		if entry != nil && entry.Flags&(shared.FlagWrite|shared.FlagNoQueue) == 0 && !conn.InTransaction && conn.ReadOnlyCtx != nil {
			cmd.Context = conn.ReadOnlyCtx
		} else {
			cmd.Context = conn.EffectsCtx
		}
	}

	// Transactions prepare commands here; SSI runs them on the MULTI snapshot.
	if conn.InTransaction {
		noQueue := entry != nil && entry.Flags&shared.FlagNoQueue != 0
		if !noQueue {
			if cmd.Type == shared.CmdUnknown {
				conn.TxnAborted = true
				h.logger.LogUnknownCommand(cmd, conn.RemoteAddr)

				if len(cmd.Args) > 0 {
					w.WriteUnknownCommand(cmd.Type.String(), cmd.Args)
				} else {
					w.WriteError("ERR unknown command")
				}

				return
			}

			h.queueCommand(cmd, w, conn, db)

			return
		}
	}

	// Dispatch via registry
	if entry == nil {
		h.logger.LogUnknownCommand(cmd, conn.RemoteAddr)

		if len(cmd.Args) > 0 {
			w.WriteUnknownCommand(cmd.Type.String(), cmd.Args)
		} else {
			w.WriteError("ERR unknown command")
		}

		return
	}

	// ConnHandler: command handles everything internally (blocking, auth, pubsub, scripting)
	if entry.ConnHandler != nil {
		// Per-key ACL check for ConnHandler commands that touch data keys
		if entry.Keys != nil && conn.User != nil {
			isWrite := entry.Flags&shared.FlagWrite != 0
			for _, key := range entry.Keys(cmd) {
				if err := h.aclManager.CheckKey(conn.User, key, isWrite); err != nil {
					h.aclManager.LogDenied("key", key, cmd.Type.String(), conn.Username, conn.RemoteAddr)
					w.WriteError(fmt.Sprintf("NOPERM this user has no permissions to access key '%s'", key))

					return
				}
			}
		}

		const maxTxnRetries = 10

		for attempt := 0; ; attempt++ {
			savedLen := w.Buffer().Len()
			runDataCommand(entry, cmd, w, func() { entry.ConnHandler(cmd, w, db, conn) })

			if cmd.Context != nil && !conn.InTransaction {
				err := cmd.Context.Flush()
				if errors.Is(err, effects.ErrTxnAborted) && attempt < maxTxnRetries {
					// Only retry implicit transactions (single-command BeginTx like INCR).
					// EXEC consumes and destroys the MULTI state — retrying would
					// hit "ERR EXEC without MULTI" and leak partially-applied effects.
					if cmd.Type == shared.CmdExec {
						w.Buffer().Truncate(savedLen)
						w.WriteNullArray() // abort: client sees nil (same as WATCH conflict)

						break
					}

					w.Buffer().Truncate(savedLen)

					continue
				}

				if err != nil {
					slog.Error("effects flush failed", "error", err)
					w.Buffer().Truncate(savedLen)
					writeFlushError(w, err)
				}
			}

			break
		}

		return
	}

	// Standard handler: validate → ACL key check → execute
	var trackStart time.Time
	if entry.Flags&(shared.FlagTrackGet|shared.FlagTrackSet) != 0 {
		trackStart = time.Now()
	}

	var (
		valid  bool
		keys   []string
		runner shared.CommandRunner
	)

	func() {
		if tracing.Enabled() {
			_, prepSpan := tracing.Tracer().Start(ctx, "handler.prepare")
			defer prepSpan.End()
		}

		valid, keys, runner = entry.Handler(cmd, w, db)
	}()

	// Per-key ACL check
	if valid && len(keys) > 0 && conn.User != nil {
		isWrite := entry.Flags&shared.FlagWrite != 0
		for _, key := range keys {
			if err := h.aclManager.CheckKey(conn.User, key, isWrite); err != nil {
				h.aclManager.LogDenied("key", key, cmd.Type.String(), conn.Username, conn.RemoteAddr)
				w.WriteError(fmt.Sprintf("NOPERM this user has no permissions to access key '%s'", key))

				return
			}
		}
	}

	if valid && entry.Flags&shared.FlagWrite != 0 {
		if key := protectedWriteKey(cmd.Type, keys); key != "" {
			w.WriteError("ERR cannot write to internal key '" + key + "'")
			return
		}
	}

	// Adaptive serialization: forward write commands to the serialization leader
	if effects.ForwardingEnabled() && valid && entry.Flags&shared.FlagWrite != 0 && cmd.Runtime != nil && entry.Keys != nil {
		var fwdSpan trace.Span
		if tracing.Enabled() {
			_, fwdSpan = tracing.Tracer().Start(ctx, "handler.forward_check")
		}

		fwdKeys := entry.Keys(cmd)
		if len(fwdKeys) > 0 {
			if result := cmd.Runtime.Forward(cmd.Type.String(), cmd.Args, fwdKeys, conn.Username); result != nil {
				w.WriteRaw(result)

				if fwdSpan != nil {
					fwdSpan.End()
				}

				return
			}
		}

		if fwdSpan != nil {
			fwdSpan.End()
		}
	}

	if valid {
		flags := entry.Flags | cmd.TxnFlags
		implicit := cmd.Context != nil && !conn.InTransaction && flags&(shared.FlagTxnWrite|shared.FlagTxnObserve) != 0
		maxTxnRetries := 10
		if implicit {
			maxTxnRetries = 32
			previous := cmd.Context.TxnOpts()
			defer cmd.Context.SetTxnOpts(previous)
			opts := effects.ContextWith(effects.MvccViewTransactionalScope)
			if flags&shared.FlagTxnObserve != 0 {
				opts |= effects.ContextWith(effects.EmitReadObservations)
			}
			cmd.Context.SetTxnOpts(opts)
		}

		var runSpan trace.Span
		if tracing.Enabled() {
			_, runSpan = tracing.Tracer().Start(ctx, "handler.run")
		}

		for attempt := 0; ; attempt++ {
			savedLen := w.Buffer().Len()

			if implicit {
				// A runner can capture values derived from the aborted snapshot.
				if attempt > 0 {
					valid, _, runner = entry.Handler(cmd, w, db)
					if !valid {
						break
					}
				}
				cmd.Context.BeginTx()
			}
			runDataCommand(entry, cmd, w, runner)

			if cmd.Context != nil && !conn.InTransaction {
				err := cmd.Context.Flush()
				if errors.Is(err, effects.ErrTxnAborted) && attempt < maxTxnRetries {
					w.Buffer().Truncate(savedLen)
					if implicit {
						// Spread competitors across a 1–32 ms window before
						// selecting the next snapshot. No lock is held here.
						time.Sleep(rand.N(time.Millisecond << min(attempt, 5)))
					}

					continue
				}

				if err != nil {
					slog.Error("effects flush failed", "error", err)
					w.Buffer().Truncate(savedLen)
					writeFlushError(w, err)
				}
			}

			break
		}

		if runSpan != nil {
			runSpan.End()
		}
	}

	// Latency tracking
	if entry.Flags&shared.FlagTrackGet != 0 && h.stats != nil {
		h.stats.RecordGetLatency(time.Since(trackStart))
	}

	if entry.Flags&shared.FlagTrackSet != 0 && h.stats != nil {
		h.stats.RecordSetLatency(time.Since(trackStart))
	}
}

// Connection command handlers

func (h *Handler) handlePing(cmd *shared.Command, w *shared.Writer) {
	if len(cmd.Args) == 0 {
		w.WritePong()
	} else if len(cmd.Args) == 1 {
		w.WriteBulkString(cmd.Args[0])
	} else {
		w.WriteWrongNumArguments("ping")
	}
}

// handlePingPubSub handles PING in pub/sub mode
func (h *Handler) handlePingPubSub(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	// RESP3: PING in pub/sub returns simple PONG (or bulk with argument)
	// RESP2: PING in pub/sub returns ["pong", <argument>] array format
	if conn.Protocol == shared.RESP3 {
		// RESP3 pub/sub: same as regular PING
		if len(cmd.Args) == 0 {
			w.WritePong()
		} else if len(cmd.Args) == 1 {
			w.WriteBulkString(cmd.Args[0])
		} else {
			w.WriteWrongNumArguments("ping")
		}
	} else {
		// RESP2 pub/sub: returns ["pong", <argument>] array
		w.WriteArray(2)
		w.WriteBulkStringStr("pong")

		if len(cmd.Args) > 0 {
			w.WriteBulkString(cmd.Args[0])
		} else {
			w.WriteBulkStringStr("")
		}
	}
}

func (h *Handler) handleEcho(cmd *shared.Command, w *shared.Writer) {
	if len(cmd.Args) != 1 {
		w.WriteWrongNumArguments("echo")

		return
	}

	w.WriteBulkString(cmd.Args[0])
}

func (h *Handler) handleAuth(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	var username, password string

	switch len(cmd.Args) {
	case 1:
		// AUTH password (use default user)
		username = defaultUsername
		password = string(cmd.Args[0])
	case 2:
		// AUTH username password
		username = string(cmd.Args[0])
		password = string(cmd.Args[1])
	default:
		w.WriteWrongNumArguments("auth")

		return
	}

	user, err := h.aclManager.Authenticate(username, password)
	if err != nil {
		conn.User = nil
		conn.Username = ""
		h.aclManager.LogDenied("auth", "toplevel", "", username, conn.RemoteAddr)
		w.WriteError("WRONGPASS invalid username-password pair or user is disabled")

		return
	}

	conn.User = user
	conn.Username = user.Name

	w.WriteOK()
}

func (h *Handler) handleSelect(cmd *shared.Command, w *shared.Writer) {
	if len(cmd.Args) != 1 {
		w.WriteWrongNumArguments("select")

		return
	}

	// There is a single database; only SELECT 0 is valid.
	index, ok := shared.ParseInt64(cmd.Args[0])
	if !ok || index != 0 {
		w.WriteError("ERR DB index is out of range")

		return
	}

	w.WriteOK()
}

func (h *Handler) handleHello(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	// HELLO [protover [AUTH username password] [SETNAME clientname]]
	requestedVersion := shared.ProtocolVersion(2) // Default to RESP2

	// Parse arguments
	i := 0

	if len(cmd.Args) > 0 {
		ver, ok := shared.ParseInt64(cmd.Args[0])
		if !ok || (ver != 2 && ver != 3) {
			w.WriteError("NOPROTO unsupported protocol version")

			return
		}

		requestedVersion = shared.ProtocolVersion(ver)
		i = 1
	}

	// Parse optional AUTH and SETNAME
	for i < len(cmd.Args) {
		arg := shared.ToUpper(cmd.Args[i])
		switch string(arg) {
		case "AUTH":
			if i+2 >= len(cmd.Args) {
				w.WriteWrongNumArguments("hello")

				return
			}
			// AUTH username password
			username := string(cmd.Args[i+1])
			password := string(cmd.Args[i+2])

			user, err := h.aclManager.Authenticate(username, password)
			if err != nil {
				conn.User = nil
				conn.Username = ""
				h.aclManager.LogDenied("auth", "toplevel", "", username, conn.RemoteAddr)
				w.WriteError("WRONGPASS invalid username-password pair or user is disabled")

				return
			}

			conn.User = user
			conn.Username = user.Name
			i += 3
		case "SETNAME":
			if i+1 >= len(cmd.Args) {
				w.WriteWrongNumArguments("hello")

				return
			}

			conn.ClientName = string(cmd.Args[i+1])
			i += 2
		default:
			i++
		}
	}

	// If no AUTH was provided and user is nil, try default user
	if conn.User == nil {
		if defaultUser, ok := h.aclManager.AuthenticateDefault(); ok {
			conn.User = defaultUser
			conn.Username = defaultUser.Name
		}
	}

	// Switch protocol version
	conn.Protocol = requestedVersion
	w.SetProtocol(requestedVersion)

	// Return server info as a map (RESP3) or flat array (RESP2)
	w.WriteMap(7) // server, version, proto, id, mode, role, modules

	w.WriteBulkStringStr("server")
	w.WriteBulkStringStr("swytch")

	w.WriteBulkStringStr("version")
	w.WriteBulkStringStr(redisCompatVersion)

	w.WriteBulkStringStr("proto")
	w.WriteInteger(int64(conn.Protocol))

	w.WriteBulkStringStr("id")
	w.WriteInteger(1) // Connection ID (simplified)

	w.WriteBulkStringStr("mode")
	w.WriteBulkStringStr("standalone")

	w.WriteBulkStringStr("role")
	w.WriteBulkStringStr("master")

	w.WriteBulkStringStr("modules")
	w.WriteArray(0) // No modules
}

// Transaction command handlers

// queueCommand adds a command to the transaction queue using the registry.
func (h *Handler) queueCommand(cmd *shared.Command, w *shared.Writer, conn *shared.Connection, db *shared.Database) {
	if conn.SSITransaction && !ssiCommandAllowed(cmd.Type) {
		conn.TxnAborted = true

		w.WriteError("ERR command '" + cmd.Type.String() + "' cannot be used inside an SSI transaction")

		return
	}

	entry := h.cmds.Lookup(cmd.Type)
	if entry == nil {
		w.WriteError("ERR unknown command '" + cmd.Type.String() + "'")

		conn.TxnAborted = true

		return
	}

	// Copy the command args since they may be pooled and the original
	// cmd will be returned to the pool after ExecuteInto returns.
	argsCopy := make([][]byte, len(cmd.Args))
	for i, arg := range cmd.Args {
		argsCopy[i] = make([]byte, len(arg))
		copy(argsCopy[i], arg)
	}

	// Create a stable copy so runner closures don't reference a recycled cmd.
	cmdCopy := &shared.Command{
		Type:    cmd.Type,
		Args:    argsCopy,
		Context: cmd.Context,
		Runtime: cmd.Runtime,
	}

	// Use TxnPrepare if available (blocking->non-blocking fallbacks, conn-needing commands),
	// otherwise fall back to Handler.
	var (
		valid  bool
		keys   []string
		runner shared.CommandRunner
	)

	if entry.TxnPrepare != nil {
		valid, keys, runner = entry.TxnPrepare(cmdCopy, w, db, conn)
	} else if entry.Handler != nil {
		valid, keys, runner = entry.Handler(cmdCopy, w, db)
	} else {
		// ConnHandler-only commands without TxnPrepare cannot be queued
		w.WriteError("ERR command '" + cmd.Type.String() + "' cannot be used inside a transaction")

		conn.TxnAborted = true

		return
	}

	if !valid {
		conn.TxnAborted = true

		return
	}

	preparedRunner := runner
	runner = func() { runDataCommand(entry, cmdCopy, w, preparedRunner) }

	if conn.SSITransaction {
		// TxnPrepare may omit keys (for example EVAL); use the registry's
		// extractor as well before exposing any snapshot data.
		if entry.Keys != nil {
			keys = append(keys, entry.Keys(cmdCopy)...)
		}

		isWrite := entry.Flags&shared.FlagWrite != 0

		for _, key := range keys {
			if conn.User != nil {
				if err := h.aclManager.CheckKey(conn.User, key, isWrite); err != nil {
					conn.TxnAborted = true

					h.aclManager.LogDenied("key", key, cmd.Type.String(), conn.Username, conn.RemoteAddr)
					w.WriteError(fmt.Sprintf("NOPERM this user has no permissions to access key '%s'", key))

					return
				}
			}
		}
	}

	if entry.Flags&shared.FlagWrite != 0 {
		if key := protectedWriteKey(cmd.Type, keys); key != "" {
			conn.TxnAborted = true
			w.WriteError("ERR cannot write to internal key '" + key + "'")
			return
		}
	}

	if conn.SSITransaction {
		start := w.Buffer().Len()

		runner()

		if !conn.InScript {
			conn.BufferedResults = append(conn.BufferedResults, bytes.Clone(w.Buffer().Bytes()[start:]))
		}

		return
	}

	conn.QueuedCmds = append(conn.QueuedCmds, shared.QueuedCommand{
		Type:   cmdCopy.Type,
		Args:   argsCopy,
		Keys:   keys,
		Runner: runner,
	})

	w.WriteQueued()
}

// These handlers operate outside the transaction context, or enumerate the
// live index rather than the snapshot. They cannot provide SSI semantics.
func ssiCommandAllowed(cmd shared.CommandType) bool {
	//exhaustive:ignore
	switch cmd {
	case shared.CmdFlushDB, shared.CmdFlushAll, shared.CmdPublish,
		shared.CmdSubscribe, shared.CmdUnsubscribe, shared.CmdPSubscribe, shared.CmdPUnsubscribe,
		shared.CmdKeys, shared.CmdScan, shared.CmdRandomKey, shared.CmdDBSize:
		return false
	default:
		return true
	}
}

// handleMulti starts a transaction
func (h *Handler) handleMulti(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	if len(cmd.Args) != 0 {
		w.WriteWrongNumArguments("multi")

		return
	}

	if conn.InTransaction {
		w.WriteError("ERR MULTI calls can not be nested")

		return
	}

	if h.ssi {
		if conn.EffectsCtx == nil {
			w.WriteError("ERR SSI requires the effects engine")

			return
		}

		conn.EffectsCtx.BeginTx()
		conn.SSITransaction = true
	}

	conn.InTransaction = true
	conn.TxnAborted = false

	w.WriteOK()
}

// handleDiscard aborts a transaction
func (h *Handler) handleDiscard(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	if len(cmd.Args) != 0 {
		w.WriteWrongNumArguments("discard")

		return
	}

	if !conn.InTransaction {
		w.WriteError("ERR DISCARD without MULTI")

		return
	}

	cmd.Context.Abort()
	conn.ResetTransaction()
	w.WriteOK()
}

// handleWatch watches keys for modifications
func (h *Handler) handleWatch(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	if len(cmd.Args) == 0 {
		w.WriteWrongNumArguments("watch")

		return
	}

	if conn.InTransaction {
		w.WriteError("ERR WATCH inside MULTI is not allowed")

		return
	}

	// Register each key on the effects context for optimistic locking.
	// BeginTx (called at EXEC time) will emit NOOPs to establish causal deps.
	for _, keyArg := range cmd.Args {
		if err := cmd.Context.Watch(string(keyArg)); err != nil {
			// A half-watched key set is unusable for EXEC's verdict.
			cmd.Context.ClearWatches()
			w.WriteError(err.Error())

			return
		}
	}

	w.WriteOK()
}

// handleUnwatch clears all watched keys
func (h *Handler) handleUnwatch(cmd *shared.Command, w *shared.Writer) {
	if len(cmd.Args) != 0 {
		w.WriteWrongNumArguments("unwatch")

		return
	}

	cmd.Context.ClearWatches()
	w.WriteOK()
}

// handleExec executes a transaction
func (h *Handler) handleExec(cmd *shared.Command, w *shared.Writer, conn *shared.Connection) {
	if len(cmd.Args) != 0 {
		w.WriteWrongNumArguments("exec")

		return
	}

	if !conn.InTransaction {
		w.WriteError("ERR EXEC without MULTI")

		return
	}

	// Check if transaction was aborted due to command errors during queueing
	if conn.TxnAborted {
		cmd.Context.Abort()
		conn.ResetTransaction()
		// Check if the abort was due to BUSY (script timeout)
		if h.scriptEngine.IsScriptTimedOut() {
			w.WriteError("EXECABORT Transaction discarded because of previous errors. BUSY Redis is busy running a script.")
		} else {
			w.WriteError("EXECABORT Transaction discarded because of previous errors.")
		}

		return
	}

	// Check if there's a timed-out script running - EXEC must fail with BUSY
	if h.scriptEngine.IsScriptTimedOut() {
		cmd.Context.Abort()
		conn.ResetTransaction()
		w.WriteError("EXECABORT Transaction discarded because of: BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")

		return
	}

	// Adaptive serialization: forward the entire EXEC to the leader if any
	// queued command touches a serialized key.
	if !conn.SSITransaction && effects.ForwardingEnabled() && cmd.Runtime != nil {
		fwdCmds := make([]effects.ForwardCommand, len(conn.QueuedCmds))
		for i, qcmd := range conn.QueuedCmds {
			fwdCmds[i] = effects.ForwardCommand{
				Name: qcmd.Type.String(),
				Args: qcmd.Args,
				Keys: qcmd.Keys,
			}
		}

		var watchKeys []string
		for _, wk := range conn.WatchedKeys {
			watchKeys = append(watchKeys, wk.Key)
		}

		if result := cmd.Runtime.ForwardExec(fwdCmds, watchKeys, conn.Username); result != nil {
			conn.ResetTransaction()
			cmd.Context.ClearWatches()
			w.WriteRaw(result)

			return
		}
	}

	// Begin a transaction on the effects context, then validate any
	// WATCH observations. CheckWatches must be called after BeginTx so
	// the transactional NOOPs get IsTransactional=true in the Bind.
	cmd.Context.BeginTx()

	if !cmd.Context.CheckWatches() {
		cmd.Context.Abort()
		conn.ResetTransaction()
		w.WriteNullArray()

		return
	}

	if conn.SSITransaction {
		// Results have already been observed. Never replay or forward these
		// commands against a different snapshot; Flush decides the commit.
		w.WriteArray(len(conn.BufferedResults))

		for _, result := range conn.BufferedResults {
			w.WriteRaw(result)
		}

		conn.ResetTransaction()

		return
	}

	// Execute all queued commands
	numCmds := len(conn.QueuedCmds)
	w.WriteArray(numCmds)

	for _, qcmd := range conn.QueuedCmds {
		if qcmd.Runner != nil {
			qcmd.Runner()
		} else {
			w.WriteError("ERR internal error: no runner for command")
		}
	}

	// Clear transaction state (but NOT the effects context — Flush
	// happens in the handler loop after we return)
	conn.ResetTransaction()
}

// initRegistry builds the command dispatch table by calling per-file registration functions.
func (h *Handler) initRegistry() {
	h.registerConnectionCommands()
	h.registerTransactionCommands()
	h.registerSortCommands()
	h.registerServerCommands()
	h.registerAclCommands()
	h.registerReplicationStubs()

	// Merge module-registered commands (e.g., zset)
	for _, me := range shared.GetModuleRegistrations() {
		h.cmds.Register(me.Cmd, me.Entry)
	}
}

// registerConnectionCommands registers PING, ECHO, AUTH, SELECT, QUIT, HELLO.
func (h *Handler) registerConnectionCommands() {
	h.cmds.Register(shared.CmdPing, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			if conn.InPubSubMode() {
				h.handlePingPubSub(cmd, w, conn)
			} else {
				h.handlePing(cmd, w)
			}
		},
		TxnPrepare: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, _ *shared.Connection) (bool, []string, shared.CommandRunner) {
			return true, nil, func() { h.handlePing(cmd, w) }
		},
		Flags: shared.FlagPubSub,
	})
	h.cmds.Register(shared.CmdEcho, &shared.CommandEntry{
		Handler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database) (bool, []string, shared.CommandRunner) {
			return true, nil, func() { h.handleEcho(cmd, w) }
		},
	})
	h.cmds.Register(shared.CmdAuth, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleAuth(cmd, w, conn)
		},
		Flags: shared.FlagNoAuth,
	})
	h.cmds.Register(shared.CmdSelect, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleSelect(cmd, w)
		},
		TxnPrepare: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) (bool, []string, shared.CommandRunner) {
			return true, nil, func() { h.handleSelect(cmd, w) }
		},
	})
	h.cmds.Register(shared.CmdQuit, &shared.CommandEntry{
		ConnHandler: func(_ *shared.Command, _ *shared.Writer, _ *shared.Database, _ *shared.Connection) {},
		Flags:       shared.FlagNoAuth | shared.FlagNoQueue | shared.FlagPubSub,
	})
	h.cmds.Register(shared.CmdHello, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleHello(cmd, w, conn)
		},
		Flags: shared.FlagNoAuth,
	})
	h.cmds.Register(shared.CmdNoop, &shared.CommandEntry{
		ConnHandler: func(_ *shared.Command, _ *shared.Writer, _ *shared.Database, _ *shared.Connection) {},
	})
}

// registerTransactionCommands registers MULTI, EXEC, DISCARD, WATCH, UNWATCH.
func (h *Handler) registerTransactionCommands() {
	h.cmds.Register(shared.CmdMulti, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleMulti(cmd, w, conn)
		},
		Flags: shared.FlagNoQueue,
	})
	h.cmds.Register(shared.CmdExec, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, db *shared.Database, conn *shared.Connection) {
			h.handleExec(cmd, w, conn)
		},
		Flags: shared.FlagNoQueue,
	})
	h.cmds.Register(shared.CmdDiscard, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleDiscard(cmd, w, conn)
		},
		Flags: shared.FlagNoQueue,
	})
	h.cmds.Register(shared.CmdWatch, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, db *shared.Database, conn *shared.Connection) {
			h.handleWatch(cmd, w, conn)
		},
		Flags: shared.FlagNoQueue,
	})
	h.cmds.Register(shared.CmdUnwatch, &shared.CommandEntry{
		ConnHandler: func(cmd *shared.Command, w *shared.Writer, _ *shared.Database, conn *shared.Connection) {
			h.handleUnwatch(cmd, w)
		},
		Flags: shared.FlagNoQueue,
	})
}

// HandleForwardedTransaction implements cluster.ForwardHandler.
// Executes forwarded commands locally and returns raw RESP bytes.
func (h *Handler) HandleForwardedTransaction(tx *pb.ForwardedTransaction) *pb.ForwardedResponse {
	if len(tx.GetCommands()) == 0 {
		return &pb.ForwardedResponse{Error: true, ErrorMessage: "empty transaction"}
	}

	db := h.dbManager.DB()

	// Create a synthetic connection with InScript=true (non-blocking, no pubsub)
	conn := &shared.Connection{
		InScript: true,
	}
	if h.engine != nil {
		conn.EffectsCtx = h.engine.NewContext()
		conn.ReadOnlyCtx = h.engine.NewReadOnlyContext()
	}

	// Apply the authorization context from the origin node
	username := tx.GetAuthorizedUser()
	if username == "" {
		username = defaultUsername
	}

	user := h.aclManager.GetUser(username)
	if user == nil {
		return &pb.ForwardedResponse{Error: true, ErrorMessage: "NOPERM unknown user '" + username + "'"}
	}

	if !user.Enabled {
		return &pb.ForwardedResponse{Error: true, ErrorMessage: "NOPERM user '" + username + "' is disabled"}
	}

	conn.User = user
	conn.Username = username

	var respBuf bytes.Buffer

	w := shared.NewWriter(&respBuf)

	if len(tx.GetCommands()) == 1 {
		// Single command: execute directly via ExecuteInto
		fc := tx.GetCommands()[0]
		cmdType := shared.ParseCommandType(fc.GetCommandName())
		cmd := &shared.Command{
			Type: cmdType,
			Args: fc.GetArgs(),
		}
		h.ExecuteInto(cmd, w, conn)
	} else {
		// Multi-command transaction: queue all commands, then execute via handleExec
		conn.InTransaction = true

		// Queue each command
		for _, fc := range tx.GetCommands() {
			cmdType := shared.ParseCommandType(fc.GetCommandName())

			cmd := &shared.Command{
				Type: cmdType,
				Args: fc.GetArgs(),
			}
			if h.engine != nil && conn.EffectsCtx != nil {
				cmd.Runtime = h.engine
				cmd.Context = conn.EffectsCtx
			}

			// Runners capture this writer. Discard only the preparation replies,
			// so execution writes its results into the forwarded response.
			h.queueCommand(cmd, w, conn, db)
			respBuf.Reset()
		}

		// Set up WATCH keys if present
		if conn.EffectsCtx != nil {
			for _, wk := range tx.GetWatchedKeys() {
				if err := conn.EffectsCtx.Watch(string(wk)); err != nil {
					// A half-watched key set is unusable for EXEC's verdict —
					// fail the forwarded transaction back to the origin node.
					conn.ResetTransaction()
					conn.EffectsCtx.ClearWatches()

					return &pb.ForwardedResponse{Error: true, ErrorMessage: err.Error()}
				}
			}
		}

		// Execute the transaction
		execCmd := &shared.Command{Type: shared.CmdExec}
		if h.engine != nil && conn.EffectsCtx != nil {
			execCmd.Runtime = h.engine
			execCmd.Context = conn.EffectsCtx
		}

		h.handleExec(execCmd, w, conn)

		// Flush effects
		if conn.EffectsCtx != nil {
			if err := conn.EffectsCtx.Flush(); err != nil {
				respBuf.Reset()

				if errors.Is(err, effects.ErrTxnAborted) {
					w.WriteNullArray()
				} else {
					// Preserve the Redis error code. Transport-level ErrorMessage
					// is prefixed with ERR by the forwarding engine.
					writeFlushError(w, err)
				}
			}
		}
	}

	return &pb.ForwardedResponse{RespData: respBuf.Bytes()}
}
