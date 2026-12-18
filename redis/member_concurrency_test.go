package redis

import (
	"strconv"
	"strings"
	"testing"

	"github.com/swytchdb/swytch/redis/shared"
)

func TestConcurrentMemberInsertion(t *testing.T) {
	addr, cleanup := startRedisTestServer(t)
	defer cleanup()
	c := newRedisClient(t, addr)
	defer c.close()

	for _, key := range []string{"zgt", "zlt"} {
		c.sendCommand("ZADD", key, "2", "m")
		if got := c.readReply(); got != "1" {
			t.Fatal(got)
		}
	}
	for _, tc := range []struct {
		write, read []string
		want        string
	}{
		{[]string{"ZADD", "z", "1", "m"}, []string{"ZSCORE", "z", "m"}, "1"},
		{[]string{"ZADD", "znx", "NX", "1", "m"}, []string{"ZSCORE", "znx", "m"}, "1"},
		{[]string{"ZADD", "zgt", "GT", "CH", "3", "m"}, []string{"ZSCORE", "zgt", "m"}, "3"},
		{[]string{"ZADD", "zlt", "LT", "CH", "1", "m"}, []string{"ZSCORE", "zlt", "m"}, "1"},
		{[]string{"HSETNX", "h", "f", "v"}, []string{"HGET", "h", "f"}, "v"},
		{[]string{"SADD", "s", "m"}, []string{"SISMEMBER", "s", "m"}, "1"},
		{[]string{"GEOADD", "g", "0", "0", "m"}, []string{"ZCARD", "g"}, "1"},
	} {
		t.Run(tc.write[1], func(t *testing.T) {
			replies := concurrentReplies(t, addr, 16, 1, func(client *redisClient, _ int) string {
				client.sendCommand(tc.write...)
				return client.readReply()
			})
			added := 0
			for _, row := range replies {
				switch row[0] {
				case "1":
					added++
				case "0":
				default:
					t.Fatalf("%v returned %q", tc.write, row[0])
				}
			}
			c.sendCommand(tc.read...)
			if got := c.readReply(); got != tc.want || added != 1 {
				t.Errorf("%v reported %d changes, %v returned %q, want one change and %q", tc.write, added, tc.read, got, tc.want)
			}
		})
	}
}

func TestConcurrentZAddIncr(t *testing.T) {
	addr, cleanup := startRedisTestServer(t)
	defer cleanup()
	c := newRedisClient(t, addr)
	defer c.close()

	const clients, calls = 8, 10
	replies := concurrentReplies(t, addr, clients, calls, func(client *redisClient, _ int) string {
		client.sendCommand("ZADD", "scores", "INCR", "1", "member")
		return client.readReply()
	})
	c.sendCommand("ZSCORE", "scores", "member")
	if got := c.readReply(); got != strconv.Itoa(clients*calls) {
		t.Errorf("final score = %q, want %d", got, clients*calls)
	}
	seen := make([]bool, clients*calls+1)
	for _, row := range replies {
		for _, reply := range row {
			n, err := strconv.Atoi(reply)
			if err != nil || n < 1 || n > clients*calls || seen[n] {
				t.Fatalf("invalid or duplicate ZADD INCR reply %q", reply)
			}
			seen[n] = true
		}
	}
}

// Commit the second command between the first command's write and its bind.
// A successful retry hides false conflicts from the client, so count attempts too.
func TestMemberCertification(t *testing.T) {
	for _, tc := range []struct {
		name, seed, first, second, check, want string
		attempts                               int
	}{
		{"set", "SADD k seed", "SADD k a", "SADD k b", "SCARD k", ":3", 1},
		{"remove", "SADD k a b seed", "SREM k a", "SREM k b", "SCARD k", ":1", 1},
		{"move", "SADD k a b seed", "SMOVE k target a", "SREM k b", "SCARD k", ":1", 1},
		{"sorted", "ZADD k 0 seed", "ZADD k NX 1 a", "ZADD k 2 b", "ZCARD k", ":3", 1},
		{"hash", "HSET k seed v", "HSETNX k a v", "HSETNX k b v", "HLEN k", ":3", 1},
		{"geo", "GEOADD k 0 0 seed", "GEOADD k 1 1 a", "GEOADD k 2 2 b", "ZCARD k", ":3", 1},
		{"overlap", "SADD k seed", "SADD k a", "SADD k a", "SCARD k", ":2", 2},
		{"skipped", "SADD k seed", "SADD k a seed", "SREM k seed", "SCARD k", ":2", 2},
		{"range", "ZADD k 0 seed", "ZREMRANGEBYRANK k 0 0", "ZADD k -1 b", "ZRANK k seed", ":0", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSSIHandler(t)
			first, second := commandClient(h), commandClient(h)
			if got := first(strings.Fields(tc.seed)...); !strings.HasPrefix(got, ":") {
				t.Fatal(got)
			}
			attempts := 0
			var original *shared.Command
			args := strings.Fields(tc.first)
			withCommandFault(h, shared.ParseCommandType([]byte(args[0])), func(cmd *shared.Command) func() {
				if original == nil {
					original = cmd
				}
				if cmd != original {
					return func() {}
				}
				attempts++
				return func() {
					if attempts == 1 {
						if got := second(strings.Fields(tc.second)...); got != ":1\r\n" {
							t.Fatalf("second returned %q", got)
						}
					}
				}
			})
			wantReply := ":1\r\n"
			switch tc.name {
			case "overlap":
				wantReply = ":0\r\n"
			case "skipped":
				wantReply = ":2\r\n"
			}
			if got := first(args...); got != wantReply {
				t.Fatalf("first returned %q", got)
			}
			if got := first(strings.Fields(tc.check)...); got != tc.want+"\r\n" {
				t.Errorf("%s returned %q", tc.check, got)
			}
			if attempts != tc.attempts {
				t.Errorf("first command attempted %d times, want %d", attempts, tc.attempts)
			}
		})
	}
}
