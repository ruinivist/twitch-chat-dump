# twitch-chat-dump

Log public Twitch chat to SQLite over one anonymous TLS connection. Build with Go 1.22 or newer:

```sh
CGO_ENABLED=0 go build .
./twitch-chat-dump -channels forsen,channel2,channel3 -db ./chat.db
```

`-channels` and `-db` override `CHANNELS` and `DB_PATH`. The database defaults
to `./chat.db`. Each transaction saves up to `-batch-size 500` messages.
The writer also flushes every `-flush-interval 2s`.

The `messages` table stores one row per message ID. `ts_ms` is Unix time in
milliseconds. Add the following values to interpret `flags`: moderator 1,
subscriber 2, VIP 4, broadcaster 8, first message 16, action 32.

```sql
SELECT ts_ms, username, text FROM messages
WHERE channel = 'forsen' ORDER BY ts_ms LIMIT 100;
```

Every five minutes the logger reports rows saved, messages dropped because
the 10,000-message buffer filled, and reconnects since startup. Twitch does
not replay messages missed during disconnects. Database errors stop the
process with a nonzero exit status and can lose uncommitted messages.
Use Ctrl+C or SIGTERM to drain the buffer and checkpoint the database.
