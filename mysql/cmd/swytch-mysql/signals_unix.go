//go:build unix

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

package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// Keep log level changes responsive while a disk sync is in progress.
func watchSignals(ctx context.Context, syncStorage func() error) func() {
	levels := make(chan os.Signal, 2)
	flush := make(chan os.Signal, 1)
	signal.Notify(levels, syscall.SIGUSR1, syscall.SIGUSR2)
	signal.Notify(flush, syscall.SIGHUP)
	ctx, cancel := context.WithCancel(ctx)
	logDone, syncDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(logDone)
		for {
			select {
			case <-ctx.Done():
				return
			case sig := <-levels:
				enabled := sig == syscall.SIGUSR1
				level := slog.LevelInfo
				if enabled {
					level = slog.LevelDebug
				}
				slog.SetLogLoggerLevel(level)
				slog.Info("debug logging", "enabled", enabled)
			}
		}
	}()
	go func() {
		defer close(syncDone)
		for {
			select {
			case <-ctx.Done():
				return
			case <-flush:
				if ctx.Err() != nil {
					return
				}
				if syncStorage == nil {
					slog.Warn("SIGHUP ignored without -data-dir")
					continue
				}
				if err := syncStorage(); err != nil {
					slog.Error("SIGHUP storage sync failed", "error", err)
				} else {
					slog.Info("SIGHUP storage sync complete")
				}
			}
		}
	}()
	return func() {
		signal.Stop(levels)
		signal.Stop(flush)
		cancel()
		<-logDone
		<-syncDone
	}
}
