package redis

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/swytchdb/engine/beacon"
	pb "github.com/swytchdb/engine/cluster/proto"
	"github.com/swytchdb/swytch/redis/shared"
)

func TestConfigSafetyBackingKeys(t *testing.T) {
	h := newHandlerWithEffects()

	t.Cleanup(func() {
		h.Close()

		if err := h.engine.Close(); err != nil {
			t.Error(err)
		}
	})

	c := newEffectsConn(h)
	if got := execCmd(h, c, shared.CmdSet, "__swytch::reserved", "unsafe"); !strings.HasPrefix(got, "-ERR cannot write to internal key") {
		t.Fatalf("internal key protection lost: %s", got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "SET", "cluster_safe_mode", "unsafe", "key_safe_mode", `{"sessions::*":"safe","sessions::public*":"unsafe"}`); got != "+OK\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdGet, "__swytch::dc"); got != "$6\r\nunsafe\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdSet, "__swytch::dc", "safe"); got != "+OK\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "GET", "cluster_safe_mode"); !strings.Contains(got, "$4\r\nsafe\r\n") {
		t.Fatalf("direct SET not reflected: %s", got)
	}

	if got := execCmd(h, c, shared.CmdHGet, "__swytch::kc", "sessions::*"); got != "$4\r\nsafe\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "SET", "key_safe_mode", `{"orders:*":"safe"}`); got != "+OK\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdHGet, "__swytch::kc", "sessions::*"); got != "$-1\r\n" {
		t.Fatalf("replacement retained old field: %s", got)
	}

	if got := execCmd(h, c, shared.CmdHSet, "__swytch::kc", "direct:*", "unsafe"); got != ":1\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "GET", "key_safe_mode"); !strings.Contains(got, `{"direct:*":"unsafe","orders:*":"safe"}`) {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "SET", "key_safe_mode", `{}`); got != "+OK\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "GET", "key_safe_mode"); !strings.Contains(got, "{}") {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdDel, "__swytch::dc"); got != ":1\r\n" {
		t.Fatal(got)
	}

	if got := execCmd(h, c, shared.CmdConfig, "GET", "cluster_safe_mode"); !strings.Contains(got, "$4\r\nsafe\r\n") {
		t.Fatal(got)
	}
}

func TestConfigSafetyValidationBeforeWrites(t *testing.T) {
	h := newHandlerWithEffects()

	t.Cleanup(func() {
		h.Close()

		if err := h.engine.Close(); err != nil {
			t.Error(err)
		}
	})

	c := newEffectsConn(h)

	for _, value := range []string{`null`, `[]`, `"safe"`, `{"x":"typo"}`, `{"x":true}`} {
		got := execCmd(h, c, shared.CmdConfig, "SET", "cluster_safe_mode", "unsafe", "key_safe_mode", value)
		if !strings.HasPrefix(got, "-ERR") {
			t.Fatalf("accepted %s: %s", value, got)
		}

		if got := execCmd(h, c, shared.CmdGet, "__swytch::dc"); got != "$-1\r\n" {
			t.Fatalf("partially applied invalid update: %s", got)
		}
	}

	for _, value := range []string{"SAFE", "true", "garbage", ""} {
		if got := execCmd(h, c, shared.CmdConfig, "SET", "cluster_safe_mode", value); !strings.HasPrefix(got, "-ERR") {
			t.Fatalf("accepted %q: %s", value, got)
		}
	}
}

func TestMembershipFieldRemoval(t *testing.T) {
	for _, mode := range []string{"direct", "multi", "ssi"} {
		t.Run(mode, func(t *testing.T) {
			h := newHandlerWithEffects()
			t.Cleanup(func() {
				h.Close()
				if err := h.engine.Close(); err != nil {
					t.Error(err)
				}
			})
			h.ssi = mode == "ssi"
			c := newEffectsConn(h)
			var replies bytes.Buffer
			w := shared.NewWriter(&replies)
			run := func(command shared.CommandType, args ...string) string {
				replies.Reset()
				var raw [][]byte
				for _, arg := range args {
					raw = append(raw, []byte(arg))
				}
				h.ExecuteInto(&shared.Command{Type: command, Args: raw}, w, c)
				return replies.String()
			}
			const key = beacon.MembershipKey
			ctx := h.engine.NewContext()
			for _, id := range []uint64{10, 20} {
				if err := ctx.Emit(&pb.Effect{
					Key: []byte(key),
					Kind: &pb.Effect_Data{Data: &pb.DataEffect{
						Op: pb.EffectOp_INSERT_OP, Collection: pb.CollectionKind_KEYED,
						Merge: pb.MergeRule_LAST_WRITE_WINS, Id: binary.LittleEndian.AppendUint64(nil, id),
						Value: &pb.DataEffect_Raw{Raw: []byte("localhost:9000")},
					}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := ctx.Flush(); err != nil {
				t.Fatal(err)
			}
			field := string(binary.LittleEndian.AppendUint64(nil, 10))
			survivor := string(binary.LittleEndian.AppendUint64(nil, 20))
			if mode != "direct" {
				if got := run(shared.CmdMulti); got != "+OK\r\n" {
					t.Fatal(got)
				}
			}
			want := ":1\r\n"
			if mode == "multi" {
				want = "+QUEUED\r\n"
			}
			if got := run(shared.CmdHDel, key, field); got != want {
				t.Fatalf("HDEL returned %q, want %q", got, want)
			}
			if mode != "direct" {
				if got := run(shared.CmdExec); got != "*1\r\n:1\r\n" {
					t.Fatal(got)
				}
			}
			if got := run(shared.CmdHExists, key, field); got != ":0\r\n" {
				t.Fatal(got)
			}
			if got := run(shared.CmdHExists, key, survivor); got != ":1\r\n" {
				t.Fatal(got)
			}
			if mode != "direct" {
				run(shared.CmdMulti)
			}
			if got := run(shared.CmdDel, key); !strings.HasPrefix(got, "-ERR cannot write to internal key") {
				t.Fatalf("DEL returned %q", got)
			}
		})
	}
}
