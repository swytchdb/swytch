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

package mysql

import (
	"fmt"
	"strings"
	"testing"
)

func TestFilteredSubscriptionLookupJoin(t *testing.T) {
	c := newTestServer(t).session()
	c.exec("CREATE DATABASE feed")
	c.exec("USE feed")
	c.exec("CREATE TABLE subs (channel varchar(20), subscriber varchar(20), PRIMARY KEY (channel, subscriber), INDEX (subscriber))")
	c.exec("CREATE TABLE videos (id int PRIMARY KEY, author varchar(20), status int, INDEX (author))")
	var subscriptions, videos []string
	for i := 1; i <= 200; i++ {
		subscriptions = append(subscriptions, fmt.Sprintf("('channel%d','user%d')", i%50, i))
		videos = append(videos, fmt.Sprintf("(%d,'channel%d',2)", i, i%50))
	}
	c.exec("INSERT INTO subs VALUES " + strings.Join(subscriptions, ","))
	c.exec("INSERT INTO videos VALUES " + strings.Join(videos, ","))
	q := "SELECT COUNT(*) FROM videos JOIN subs ON videos.author = subs.channel WHERE subs.subscriber = 'user17' AND videos.status = 2"
	check := func() {
		t.Helper()
		rows, err := c.query("EXPLAIN FORMAT=TREE " + q)
		if err != nil {
			t.Fatal(err)
		}
		tree := strings.Join(rows, "\n")
		if !strings.Contains(tree, "LookupJoin") || !strings.Contains(tree, "keys: subs.channel") || !strings.Contains(tree, "[user17, user17]") {
			t.Fatalf("expected a bounded subscriber scan driving author lookups:\n%s", tree)
		}
		c.expect(q, "[4]")
	}
	check()
	c.exec("ANALYZE TABLE subs, videos")
	check()
}

func TestVideoLookupAfterPlaylistScan(t *testing.T) {
	s := newTestServer(t)
	c := s.session()
	c.exec("CREATE DATABASE feed")
	c.exec("USE feed")
	c.exec("CREATE TABLE playlists (id VARCHAR(20) PRIMARY KEY, owner VARCHAR(20))")
	c.exec("CREATE TABLE links (url VARCHAR(20), playlist VARCHAR(20), position INT, UNIQUE KEY (url, playlist))")
	c.exec("CREATE TABLE videos (url VARCHAR(20) PRIMARY KEY, privacy INT, banned INT, shadow INT, status INT, KEY (privacy, banned, shadow, status))")
	c.exec("INSERT INTO playlists VALUES ('p','owner')")
	c.exec("INSERT INTO links VALUES ('clip','p',1)")
	c.exec("INSERT INTO videos VALUES ('clip',0,0,0,2)")
	db, err := NewProvider(s.store).Database(c.ctx, "feed")
	if err != nil {
		t.Fatal(err)
	}
	for name, count := range map[string]int64{"playlists": 50, "links": 250, "videos": 5000} {
		table, found, err := db.GetTableInsensitive(c.ctx, name)
		if err != nil || !found {
			t.Fatalf("get %s: %v", name, err)
		}
		setCardinality(s.store.engine, table.(*Table).def.addr, count)
	}
	q := "SELECT videos.url FROM playlists JOIN links ON links.playlist = playlists.id JOIN videos ON links.url = videos.url WHERE playlists.owner = 'owner' AND videos.status = 2 AND videos.privacy = 0 AND videos.banned = 0 ORDER BY links.position LIMIT 1"
	rows, err := c.query("EXPLAIN FORMAT=TREE " + q)
	if err != nil {
		t.Fatal(err)
	}
	if tree := strings.Join(rows, "\n"); !strings.Contains(tree, "keys: links.url") {
		t.Fatalf("expected a video lookup by playlist link URL:\n%s", tree)
	}
	c.expect(q, "[clip]")
}
