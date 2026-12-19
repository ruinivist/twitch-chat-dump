package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"testing"
	"time"
)

type idleConn struct {
	net.Conn
	deadlines []time.Time
}

func (c *idleConn) SetReadDeadline(d time.Time) error {
	c.deadlines = append(c.deadlines, d)
	return c.Conn.SetReadDeadline(time.Now())
}

func TestIdleProbe(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	server.SetDeadline(time.Now().Add(5 * time.Second))
	c := &idleConn{Conn: client}
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		_, err := (socket{c}).Read(make([]byte, 1))
		done <- err
	}()
	if line, err := bufio.NewReader(server).ReadString('\n'); err != nil || line != "PING :keepalive\r\n" {
		t.Fatal(line, err)
	}
	if err := <-done; !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if len(c.deadlines) != 2 || c.deadlines[0].Before(start.Add(2*time.Minute)) ||
		c.deadlines[1].After(time.Now().Add(3*time.Minute)) || c.deadlines[1].Sub(c.deadlines[0]) != time.Minute {
		t.Fatal(c.deadlines)
	}
}

func TestChannels(t *testing.T) {
	if names, err := channels(" #Foo,foo, BAR_1,,"); err != nil || names != "#foo,#bar_1" {
		t.Fatal(names, err)
	}
	for _, raw := range []string{" , ", "foo\r\nQUIT", "foo bar"} {
		if _, err := channels(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}

func TestParseMessage(t *testing.T) {
	if got := unescape.Replace(`a\qb\`); got != "aqb" {
		t.Fatalf("unknown and trailing escapes: %q", got)
	}
	tags, prefix, cmd, payload := splitLine(`@id=abc;tmi-sent-ts=123;user-id=42;reply-parent-msg-id=a\sb\:c\\d\r\n;badges=broadcaster/1,vip/1;mod=1;subscriber=1;first-msg=1 :Alice!a@b PRIVMSG #Foo :` + "\x01ACTION  Kappa :D \x01")
	m, ok := parseMessage(tags, prefix, payload)
	if !ok || cmd != "PRIVMSG" || m.id != "abc" || m.ts != 123 || m.userID != "42" ||
		m.username != "alice" || m.channel != "foo" || m.text != " Kappa :D " ||
		m.parent == nil || *m.parent != "a b;c\\d\r\n" || m.flags != 63 {
		t.Fatalf("unexpected message: %+v", m)
	}
	start := time.Now().UnixMilli()
	m, ok = parseMessage("tmi-sent-ts=bad;vip=1;mod=0", "a!b", `#x : \s Kappa  `)
	if !ok || m.id == "" || m.ts < start || m.ts > time.Now().UnixMilli() || m.flags != vip ||
		m.parent != nil || m.text != ` \s Kappa  ` {
		t.Fatalf("unexpected fallback: %+v", m)
	}
	for _, bad := range []string{"#foo", "# :x", "foo :x", "#x y :z"} {
		if _, ok := parseMessage("", "a!b", bad); ok {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestSession(t *testing.T) {
	for _, end := range []string{"QUIT", "RECONNECT", "disconnect"} {
		t.Run(end, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client, server := net.Pipe()
			defer server.Close()
			server.SetDeadline(time.Now().Add(5 * time.Second))
			out := make(chan message, 1)
			var stats counters
			done := make(chan error, 1)
			go func() {
				done <- session(ctx, client, "#a,#b", out, &stats, new(time.Time))
			}()
			reader := bufio.NewReader(server)
			read := func() string {
				t.Helper()
				line, err := reader.ReadString('\n')
				if err != nil {
					t.Fatal(err)
				}
				return line
			}
			if read() != "CAP REQ :twitch.tv/tags twitch.tv/commands\r\n" ||
				!regexp.MustCompile(`^NICK justinfan\d{5}\r\n$`).MatchString(read()) || read() != "JOIN #a,#b\r\n" {
				t.Fatal("invalid handshake")
			}
			fmt.Fprint(server, ":x!x NOTICE #a :ignored\r\n:x!x PRIVMSG #a :one\r\n:x!x PRIVMSG #a :two\r\nPING :server\r\n")
			if read() != "PONG :server\r\n" || stats.dropped.Load() != 1 || len(out) != 1 || (<-out).text != "one" {
				t.Fatal("expected PONG and one dropped message")
			}
			switch end {
			case "QUIT":
				cancel()
				if read() != "QUIT\r\n" {
					t.Fatal("missing QUIT")
				}
			case "RECONNECT":
				fmt.Fprint(server, ":tmi.twitch.tv RECONNECT\r\n")
			case "disconnect":
				fmt.Fprint(server, "@id=abc :x!x PRIVMSG #a :trunc")
				server.Close()
			}
			select {
			case err := <-done:
				if end == "RECONNECT" && err != nil {
					t.Fatal(err)
				}
				if end == "disconnect" && (err == nil || len(out) != 0) {
					t.Fatal("expected disconnect without a partial message")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("session didn't stop")
			}
		})
	}
}
