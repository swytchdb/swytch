package redis

import (
	"strings"
	"testing"
)

func TestConcurrentStreamGroupCreate(t *testing.T) {
	addr, cleanup := startRedisTestServer(t)
	defer cleanup()
	c := newRedisClient(t, addr)
	defer c.close()
	c.sendCommand("XADD", "events", "1-0", "field", "value")
	if got := c.readReply(); got != "1-0" {
		t.Fatal(got)
	}
	replies := concurrentReplies(t, addr, 16, 1, func(client *redisClient, _ int) string {
		client.sendCommand("XGROUP", "CREATE", "events", "group", "0")
		return client.readReply()
	})
	created := 0
	for _, row := range replies {
		if row[0] == "OK" {
			created++
		} else if !strings.HasPrefix(row[0], "-BUSYGROUP") {
			t.Fatalf("unexpected XGROUP response %q", row[0])
		}
	}
	if created != 1 {
		t.Fatalf("XGROUP CREATE reported %d successes", created)
	}
}
