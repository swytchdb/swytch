package redis

import (
	"strconv"
	"testing"
)

func TestCollectionConcurrency(t *testing.T) {
	addr, cleanup := startRedisTestServer(t)
	defer cleanup()
	c := newRedisClient(t, addr)
	defer c.close()

	const clients = 12
	for _, tc := range []struct {
		write, read        []string
		first, rest, final string
	}{
		{[]string{"SETBIT", "bits", "0", "1"}, []string{"GETBIT", "bits", "0"}, "0", "1", "1"},
		{[]string{"PFADD", "hll", "member"}, []string{"PFCOUNT", "hll"}, "1", "0", "1"},
		{[]string{"JSON.SET", "doc", "$", "1", "NX"}, []string{"JSON.GET", "doc"}, "OK", "(nil)", "[1]"},
		{[]string{"LPUSH", "list", "value"}, []string{"LLEN", "list"}, "", "", strconv.Itoa(clients)},
		{[]string{"BITFIELD", "field", "INCRBY", "u8", "0", "1"}, []string{"BITFIELD_RO", "field", "GET", "u8", "0"}, "", "", strconv.Itoa(clients)},
	} {
		t.Run(tc.write[0], func(t *testing.T) {
			replies := concurrentReplies(t, addr, clients, 1, func(client *redisClient, _ int) string {
				client.sendCommand(tc.write...)
				return client.readReply()
			})
			c.sendCommand(tc.read...)
			if got := c.readReply(); got != tc.final {
				t.Errorf("final value %q, want %q", got, tc.final)
			}
			counts := map[string]int{}
			for _, r := range replies {
				counts[r[0]]++
			}
			if tc.first != "" {
				if counts[tc.first] != 1 || counts[tc.rest] != clients-1 {
					t.Errorf("unexpected replies: %v", counts)
				}
				return
			}
			for n := 1; n <= clients; n++ {
				if counts[strconv.Itoa(n)] != 1 {
					t.Fatalf("expected 1 through %d, got %v", clients, counts)
				}
			}
		})
	}
}
