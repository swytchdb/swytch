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

package register

import (
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/swytch/redis/shared"
)

// REGISTER.* exposes the engine's scalar merge rules directly. Each command
// observes the key's frontier, emits one data effect against it and replies
// OK. Nothing is reconstructed, so the stored type is not validated and the
// resulting value is not returned.

func init() {
	shared.RegisterModuleCommands(
		shared.ModuleEntry{Cmd: shared.CmdRegisterAdd, Entry: &shared.CommandEntry{Handler: handler("register.add", pb.MergeRule_ADDITIVE_INT, true), Keys: shared.KeysFirst, Flags: shared.FlagWrite}},
		shared.ModuleEntry{Cmd: shared.CmdRegisterMax, Entry: &shared.CommandEntry{Handler: handler("register.max", pb.MergeRule_MAX_INT, true), Keys: shared.KeysFirst, Flags: shared.FlagWrite}},
		shared.ModuleEntry{Cmd: shared.CmdRegisterLatch, Entry: &shared.CommandEntry{Handler: handler("register.latch", pb.MergeRule_LATCH, false), Keys: shared.KeysFirst, Flags: shared.FlagWrite}},
	)
}

// handler builds a REGISTER.* command emitting a scalar insert under rule.
// Integer arguments travel as integers so the numeric rules can fold them;
// when intOnly is false any other argument is stored as raw bytes.
func handler(name string, rule pb.MergeRule, intOnly bool) shared.HandlerFunc {
	return func(cmd *shared.Command, w *shared.Writer, _ *shared.Database) (valid bool, keys []string, runner shared.CommandRunner) {
		if len(cmd.Args) != 2 {
			w.WriteWrongNumArguments(name)

			return
		}

		key := string(cmd.Args[0])

		n, isInt := shared.ParseInt64(cmd.Args[1])
		if !isInt && intOnly {
			w.WriteNotInteger()

			return
		}

		keys = []string{key}
		valid = true

		runner = func() {
			tips, err := cmd.Context.Observe(key)
			if err != nil {
				w.WriteError(err.Error())

				return
			}

			data := &pb.DataEffect{
				Op:         pb.EffectOp_INSERT_OP,
				Merge:      rule,
				Collection: pb.CollectionKind_SCALAR,
				Value:      &pb.DataEffect_Raw{Raw: cmd.Args[1]},
			}
			if isInt {
				data.Value = &pb.DataEffect_IntVal{IntVal: n}
			}

			if err := cmd.Context.Emit(&pb.Effect{
				Key:  []byte(key),
				Kind: &pb.Effect_Data{Data: data},
			}, tips); err != nil {
				w.WriteError(err.Error())

				return
			}

			w.WriteOK()
		}

		return
	}
}
