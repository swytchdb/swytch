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
	"testing"

	"github.com/swytchdb/swytch/redis/shared"
)

// TestRegisterCommands drives REGISTER.* through the handler and reads the
// folded scalar back with GET.
func TestRegisterCommands(t *testing.T) {
	h := newHandlerWithEffects()
	defer h.Close()

	conn := newEffectsConn(h)
	buf := &bytes.Buffer{}
	w := shared.NewWriter(buf)

	run := func(typ shared.CommandType, want string, args ...string) {
		t.Helper()
		buf.Reset()

		raw := make([][]byte, len(args))
		for i, a := range args {
			raw[i] = []byte(a)
		}

		h.ExecuteInto(&shared.Command{Type: typ, Args: raw}, w, conn)

		if got := buf.String(); got != want {
			t.Errorf("%s %v: got %q, want %q", typ, args, got, want)
		}
	}

	const ok = "+OK\r\n"

	run(shared.CmdRegisterAdd, ok, "add", "5")
	run(shared.CmdRegisterAdd, ok, "add", "-2")
	run(shared.CmdGet, "$1\r\n3\r\n", "add")

	run(shared.CmdRegisterMax, ok, "max", "3")
	run(shared.CmdRegisterMax, ok, "max", "7")
	run(shared.CmdRegisterMax, ok, "max", "5")
	run(shared.CmdGet, "$1\r\n7\r\n", "max")

	// A latch supplies a default only while the value is absent.
	run(shared.CmdRegisterLatch, ok, "latch", "10")
	run(shared.CmdRegisterLatch, ok, "latch", "99")
	run(shared.CmdGet, "$2\r\n10\r\n", "latch")
	run(shared.CmdRegisterAdd, ok, "latch", "1")
	run(shared.CmdGet, "$2\r\n11\r\n", "latch")

	run(shared.CmdRegisterLatch, ok, "text", "hello")
	run(shared.CmdGet, "$5\r\nhello\r\n", "text")

	// The stored type is not validated: the effect is emitted regardless.
	run(shared.CmdRPush, ":1\r\n", "list", "x")
	run(shared.CmdRegisterAdd, ok, "list", "1")

	run(shared.CmdRegisterAdd, "-ERR value is not an integer or out of range\r\n", "add", "nope")
	run(shared.CmdRegisterMax, "-ERR wrong number of arguments for 'register.max' command\r\n", "max")

	if got, found := shared.LookupCommandName("REGISTER.LATCH"); !found || got != shared.CmdRegisterLatch {
		t.Errorf("REGISTER.LATCH lookup: got %v, %v", got, found)
	}
}
