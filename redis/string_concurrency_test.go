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
	"strconv"
	"testing"
)

func TestStringAtomicReplies(t *testing.T) {
	addr, cleanup := startRedisTestServer(t)
	defer cleanup()
	c := newRedisClient(t, addr)
	defer c.close()

	const clients = 16
	// SET NX is dispatched separately from SETNX.
	replies := concurrentReplies(t, addr, clients, 1, func(client *redisClient, i int) string {
		client.sendCommand("SET", "lock", strconv.Itoa(i), "NX", "EX", "600")
		return client.readReply()
	})
	stored := c.get("lock")
	winners := 0
	for i, r := range replies {
		switch r[0] {
		case "OK":
			winners++
			if stored != strconv.Itoa(i) {
				t.Errorf("SET NX winner %d, stored %q", i, stored)
			}
		case "(nil)":
		default:
			t.Fatalf("unexpected SET NX reply %q", r[0])
		}
	}
	if winners != 1 {
		t.Errorf("SET NX winners = %d, want 1", winners)
	}

	// A past expiry still has to satisfy NX before deleting a key.
	c.sendCommand("PEXPIREAT", "lock", "1", "NX")
	if reply := c.readReply(); reply != "0" || c.get("lock") != stored {
		t.Errorf("PEXPIREAT NX on volatile key returned %q, want 0 and unchanged value", reply)
	}

	replies = concurrentReplies(t, addr, clients, 1, func(client *redisClient, i int) string {
		client.sendCommand("DEL", "lock")
		return client.readReply()
	})
	deleted := 0
	for _, r := range replies {
		switch r[0] {
		case "1":
			deleted++
		case "0":
		default:
			t.Fatalf("unexpected DEL reply %q", r[0])
		}
	}
	if got := c.get("lock"); deleted != 1 || got != "(nil)" {
		t.Errorf("DEL returned %d successes, stored %q", deleted, got)
	}
}
