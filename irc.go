package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type message struct {
	id, channel, userID, username, text string
	ts                                  int64
	parent                              *string
	flags                               uint8
}

const (
	mod uint8 = 1 << iota
	subscriber
	vip
	broadcaster
	firstMsg
	action
)

var unescape = strings.NewReplacer(`\s`, " ", `\:`, ";", `\\`, `\`, `\r`, "\r", `\n`, "\n", `\`, "")

func splitLine(line string) (tags, prefix, cmd, payload string) {
	if strings.HasPrefix(line, "@") {
		tags, line, _ = strings.Cut(line[1:], " ")
	}
	if strings.HasPrefix(line, ":") {
		prefix, line, _ = strings.Cut(line[1:], " ")
	}
	cmd, payload, _ = strings.Cut(line, " ")
	return
}

var flagTags = map[string]uint8{"mod": mod, "subscriber": subscriber, "vip": vip, "first-msg": firstMsg}

func parseMessage(tags, prefix, payload string) (message, bool) {
	var m message
	login, _, ok := strings.Cut(prefix, "!")
	if !ok || login == "" {
		return m, false
	}
	channel, text, ok := strings.Cut(payload, " :")
	if !ok || !strings.HasPrefix(channel, "#") || len(channel) == 1 || strings.Contains(channel, " ") {
		return m, false
	}
	m.username, m.channel, m.text = strings.ToLower(login), strings.ToLower(channel[1:]), text
	if strings.HasPrefix(text, "\x01ACTION ") && strings.HasSuffix(text, "\x01") {
		m.text = text[len("\x01ACTION ") : len(text)-1]
		m.flags |= action
	}
	for tags != "" {
		var tag string
		tag, tags, _ = strings.Cut(tags, ";")
		key, value, _ := strings.Cut(tag, "=")
		switch key {
		case "id":
			m.id = unescape.Replace(value)
		case "tmi-sent-ts":
			if ts, err := strconv.ParseInt(value, 10, 64); err == nil {
				m.ts = ts
			}
		case "user-id":
			m.userID = unescape.Replace(value)
		case "reply-parent-msg-id":
			if value != "" {
				parent := unescape.Replace(value)
				m.parent = &parent
			}
		case "badges":
			for _, badge := range strings.Split(value, ",") {
				switch name, _, _ := strings.Cut(badge, "/"); name {
				case "vip":
					m.flags |= vip
				case "broadcaster":
					m.flags |= broadcaster
				}
			}
		default:
			if value == "1" {
				m.flags |= flagTags[key]
			}
		}
	}
	if m.ts <= 0 {
		m.ts = time.Now().UnixMilli()
	}
	if m.id == "" {
		data := fmt.Sprintf("%d:%s:%s", m.ts, prefix, payload)
		m.id = fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	}
	return m, true
}

func listen(ctx context.Context, join string, out chan<- message, stats *counters) {
	defer close(out)
	dialer := tls.Dialer{NetDialer: &net.Dialer{Timeout: 15 * time.Second}}
	delay := 2 * time.Second
	var lastWarning time.Time
	for ctx.Err() == nil {
		conn, err := dialer.DialContext(ctx, "tcp", "irc.chat.twitch.tv:6697")
		if err == nil {
			start := time.Now()
			err = session(ctx, conn, join, out, stats, &lastWarning)
			if time.Since(start) > time.Minute {
				delay = 2 * time.Second
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("IRC disconnected", "error", err, "retry_in", delay)
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			delay = min(2*delay, time.Minute)
		}
		stats.reconnects.Add(1)
	}
}

type socket struct{ net.Conn }

func (s socket) send(line string) error {
	if err := s.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	_, err := io.WriteString(s.Conn, line+"\r\n")
	return err
}

// Scanner keeps partial lines across the idle probe.
func (s socket) Read(p []byte) (int, error) {
	start := time.Now()
	if err := s.SetReadDeadline(start.Add(2 * time.Minute)); err != nil {
		return 0, err
	}
	n, err := s.Conn.Read(p)
	if n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		return n, err
	}
	if err := s.send("PING :keepalive"); err != nil {
		return 0, err
	}
	if err := s.SetReadDeadline(start.Add(3 * time.Minute)); err != nil {
		return 0, err
	}
	return s.Conn.Read(p)
}

func session(ctx context.Context, conn net.Conn, join string, out chan<- message, stats *counters, lastWarning *time.Time) error {
	s := socket{conn}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		s.send("QUIT")
		conn.Close()
		close(done)
	})
	defer func() {
		if stop() {
			conn.Close()
		} else {
			<-done
		}
	}()
	for _, line := range []string{
		"CAP REQ :twitch.tv/tags twitch.tv/commands",
		fmt.Sprintf("NICK justinfan%d", 10000+rand.IntN(90000)),
		"JOIN " + join,
	} {
		if err := s.send(line); err != nil {
			return err
		}
	}
	scanner := bufio.NewScanner(s)
	// A disconnect can leave a partial message that must not claim its ID.
	scanner.Split(func(data []byte, _ bool) (int, []byte, error) {
		return bufio.ScanLines(data, false)
	})
	for scanner.Scan() {
		tags, prefix, cmd, payload := splitLine(scanner.Text())
		switch cmd {
		case "PING":
			if err := s.send("PONG " + payload); err != nil {
				return err
			}
		case "RECONNECT":
			return nil
		case "PRIVMSG":
			m, ok := parseMessage(tags, prefix, payload)
			if !ok {
				continue
			}
			select {
			case out <- m:
			default:
				stats.dropped.Add(1)
				if time.Since(*lastWarning) >= time.Minute {
					slog.Warn("message buffer full; dropping messages")
					*lastWarning = time.Now()
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.EOF
}
