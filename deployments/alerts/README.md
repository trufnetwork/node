# Node alerts

Four small alerts send Telegram messages. They read the same settings file and run every few minutes from a systemd timer. `tn-pg-alert` and `tn-node-alert` run on each node. `tn-node-alert` can also watch the whole network, from a node or from a host that runs no node. `tn-leader-alert` reads the database of the network's indexer and stays off until it is given one. `tn-url-alert` watches web addresses, such as the indexer's API, and stays off until it is given some.

## tn-pg-alert: Postgres runs a program

`tn-pg-alert` sends a Telegram message when a node's Postgres container logs a statement that runs a server program, such as `COPY ... TO PROGRAM`. kwild's database role may not run programs (see `deployments/postgres-roles.sql`), so Postgres refuses the statement and logs it. Any such line means something tried, and it is worth a look.

Each run reads the container's log lines written since the last run that sent its alert. If a send fails, the next run reads the same lines again, so the alert is retried.

## tn-node-alert: the node stops or crashes

`tn-node-alert` sends a message when:

- the node's block height has not changed for 10 minutes (`STALL_MINUTES`), including when its RPC stops answering. The message repeats every hour (`REPEAT_MINUTES`) while the stall lasts, and one more message says when blocks move again.
- Docker restarted the kwild container on its own, which means it crashed. A manual restart or a recreate does not count.
- the kwild container is not running.

These messages go to the Telegram chat and the system journal. With `NODE_ALERTS=journal` they go to the journal only (`journalctl -t tn-node-alert`), and the chat hears nothing about this node. With `NODE_CONTAINER=none` the script skips these checks, for a host that only watches the network.

## tn-node-alert: the network is down

Set `GATEWAY_RPC` to the JSON-RPC address of the network's gateway, and each run also checks the network. It reads the block height from the gateway and from each node in `NODE_RPCS`, and keeps the time each one last showed a new block. A target that does not answer keeps its last height, so its clock keeps running. The network is down when:

- the gateway has shown no new block for `STALL_MINUTES`, or
- every node in `NODE_RPCS` has shown no new block for `STALL_MINUTES`, and the gateway has no block newer than theirs.

The gateway decides: while it serves blocks newer than the listed nodes have, the network counts as up, even if none of those nodes answers.

While the network is down, a message goes out and repeats every `REPEAT_MINUTES`. One more message says when blocks move again and how long they stopped. For example:

```text
TN DOWN: no new block through the gateway for 37 min, last height 3229140 seen at 09:18 UTC. The gateway is not answering. node-1: 3229140 (not answering), node-2: 3229140.
TN DOWN: no node has a new block for 36 min (node-1: 3229140 at 09:18 UTC, node-2: 3229139 at 09:18 UTC). The gateway still answers at height 3229140.
TN OK: blocks are moving again through the gateway, height 3229190, after 41 min.
```

These messages always go to the chat and the journal, whatever `NODE_ALERTS` says. A message that fails to send goes out on the next run. If the chain starts again from a lower height, delete `/var/lib/tn-alert/network-state`, or the network looks down until it passes the old height.

## tn-leader-alert: a leader-only action by another wallet

Some actions may be run by the current block leader only, such as `auto_digest` and `sign_attestation`. The leader's node runs them by itself. `tn-leader-alert` tells operators when a wallet other than the leader runs one of them. For example:

```text
TN ALERT: a leader-only action ran for a wallet other than the leader.
0x1111111111111111111111111111111111111111 ran auto_digest: 1 time(s), blocks 3229140 to 3229140
```

When three calls of one such wallet were refused within 24 hours, a notice goes out once, without a sound:

```text
TN notice: leader-only actions keep being refused for a wallet other than the leader.
0x2222222222222222222222222222222222222222 was refused 3 time(s), blocks 3229120 to 3229150: auto_digest, sign_attestation
```

After a gap in the checks, the calls of the whole gap and of the 24 hours before it count together.

Each run checks the blocks the indexer stored since the last run that sent its message, so a failed send is retried. The first run starts at the newest block, and earlier calls do not count. When no new block could be checked for `STALL_MINUTES`, because the indexer is behind or its database does not answer, one message says so, and one more says when blocks are checked again. No block is skipped in between. If the chain starts again from a lower height, delete `/var/lib/tn-alert/leader-state`, or no block is checked until it passes the old height. These messages always go to the chat and the journal, whatever `NODE_ALERTS` says.

### Set it up

Run it on one host that reaches the indexer's PostgreSQL database and has `psql`.

1. Create a database user that can only read the two tables:

   ```sql
   CREATE ROLE tn_alert LOGIN PASSWORD '...';
   GRANT SELECT ON blocks, transactions TO tn_alert;
   ```

2. Install the alerts (see below) and add to `/etc/tn-alert/telegram.env`:

   ```bash
   INDEXER_DB='host=10.0.0.3 port=5432 dbname=indexer user=tn_alert'
   INDEXER_DB_PASSWORD=...
   ```

   On a host that runs no node, also add `NODE_CONTAINER=none` and turn `tn-pg-alert` off: `sudo systemctl disable --now tn-pg-alert.timer`

3. Check that it reads the database. This prints what a range of past blocks holds. It sends no message and saves nothing:

   ```bash
   sudo tn-leader-alert --from 3200000 --to 3229140
   ```

   In a range, a wallet is listed as refused when three of its calls in that range were refused. A query stops with an error after 60 seconds. If that happens, split the range.

### Who counts as the leader

The indexer stores the leader's public key with each block, as the block's proposer. The leader's node signs its scheduled jobs with the same key, and the sender of such a transaction is that public key. So the script takes the leader from each block, not from a setting.

When an operator runs one of these actions by hand with the leader's key, for example with `kwil-cli`, the sender is the key's Ethereum address instead. Put that address in `LEADER_SENDERS`, or the call is reported.

### What the indexer shows

The indexer has one row for each transaction in a block, with the name of the action that the transaction calls.

- A transaction can call its action several times. It is still one row and counts once.
- When an agent wallet runs an action, the name is `maa_exec:<action>`. The script checks these too.
- An action can call other actions. The row names only the first one, so the script sees direct calls only.
- A row holds an error code, not the reason. Any leader-only call that ended with an error counts as refused.

The script holds the list of leader-only actions. When a migration adds one, add it there. The test compares the list with the migrations.

## tn-url-alert: an API stops answering

`tn-url-alert` calls a list of web addresses every 2 minutes. When three calls in a row fail for an address, a message goes out. It repeats every `REPEAT_MINUTES` while the address keeps failing, and one more message says when it answers again. For example:

```text
indexer-v0 DOWN: 3 checks in a row failed since 09:00 UTC. It answers HTTP 503 instead of 200.
indexer-v0 OK: it answers again, after 41 min.
```

Run it on a host other than the one it watches. Alerts that run on the same server stop together with it. These messages always go to the chat and the journal, whatever `NODE_ALERTS` says.

Add the addresses to `/etc/tn-alert/telegram.env`, as `label=url` pairs separated by spaces:

```bash
WATCH_URLS='indexer-v0=https://indexer.example.com/v0/chain/blocks?limit=1 indexer-v1:401=https://api.example.com/mainnet/v1/chain/blocks'
```

Keep the list to ten addresses. A run is stopped after 4 minutes, and an address that hangs takes 20 seconds of it.

An address must answer HTTP 200 within 20 seconds. For another answer, put the status after the label. `/v1` needs an API key and answers 401 without one, so `indexer-v1:401` shows that it is running without a key in this file. It does not show that `/v1` reaches its database. The `/v0` address of the same network shows whether that database answers.

An answer that holds `"stale":true` counts as failed. The indexer's `/v0/prediction-market/open-interest` says so when its data is more than 15 minutes old.

Where a name can lead to one of two servers, watch each server by its own address: `standby-v1:401@203.0.113.10=https://api.example.com/mainnet/v1/chain/blocks` asks 203.0.113.10 for that name. That server must answer within 5 seconds, because a switch between the two gives up early too. The message also goes out 10 days before the certificate of that server ends.

Use the public address. Inside the same AWS network, a server's `ec2-...` name leads to its private address, and a check through it misses an outage that only cuts the server off from the internet.

To check that a message arrives, add an address that does not exist, such as `test=https://indexer.example.com/no-such-page`, and remove it after the message.

## A chat shared with other teams

When other teams read the chat too, let it hear only about network outages:

1. On one host outside the nodes, install the alerts (see below) and add to its `/etc/tn-alert/telegram.env`:

   ```bash
   GATEWAY_RPC=https://gateway.example.com/rpc/v1
   NODE_RPCS='node-1=http://10.0.0.1:8484/rpc/v1 node-2=http://10.0.0.2:8484/rpc/v1'
   NODE_CONTAINER=none
   STALL_MINUTES=35
   ```

   The host must reach every address in `NODE_RPCS`. It runs no Postgres, so turn its `tn-pg-alert` off: `sudo systemctl disable --now tn-pg-alert.timer`
2. On each node, add `NODE_ALERTS=journal`. `tn-pg-alert` and `tn-url-alert` on the node still send to the chat.

## Install on a node

From a checkout of this repository on the node, or on the host that watches the network:

```bash
cd deployments/alerts
sudo ./install.sh
```

The script installs `tn-pg-alert`, `tn-node-alert`, `tn-leader-alert` and `tn-url-alert` in `/usr/local/bin`, their services and timers, and an empty settings file `/etc/tn-alert/telegram.env` (mode 600). Until the token is set, alerts go to the system journal only (`journalctl -t tn-pg-alert -t tn-node-alert -t tn-leader-alert -t tn-url-alert`).

## Set the Telegram token

1. Create a bot with [@BotFather](https://t.me/BotFather) and copy its token.
2. Add the bot to the chat that should receive alerts and find the chat id, for example from `https://api.telegram.org/bot<token>/getUpdates` after posting a message in the chat.
3. On each node, put both in `/etc/tn-alert/telegram.env`:

   ```bash
   TELEGRAM_BOT_TOKEN=123456:ABC...
   TELEGRAM_CHAT_ID=-1001234567890
   # only for a chat with topics:
   TELEGRAM_TOPIC_ID=42
   ```

4. Check that messages arrive: `sudo tn-pg-alert --test`, `sudo tn-node-alert --test`, `sudo tn-leader-alert --test` where `INDEXER_DB` is set, and `sudo tn-url-alert --test` where `WATCH_URLS` is set. The test message goes to the chat even with `NODE_ALERTS=journal`.

No restart is needed. The next timer run reads the file.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | empty | Bot token from @BotFather |
| `TELEGRAM_CHAT_ID` | empty | Chat that receives the alerts |
| `TELEGRAM_TOPIC_ID` | empty | Topic in a chat with topics, where the alerts go |
| `PG_CONTAINER` | `tn-postgres` | Name of the node's Postgres container |
| `NODE_CONTAINER` | `tn-node` | Name of the node's kwild container, or `none` to skip the checks of this node |
| `NODE_RPC` | `http://127.0.0.1:8484/rpc/v1` | The node's JSON-RPC address |
| `NODE_ALERTS` | `chat` | Where this node's messages go: `chat` (the chat and the journal) or `journal` (the journal only) |
| `NODE_LABEL` | the hostname | Node name shown in the message |
| `GATEWAY_RPC` | empty | The gateway's JSON-RPC address. Set it to watch the network |
| `NODE_RPCS` | empty | Nodes to watch with the gateway, as `label=url` pairs separated by spaces |
| `NETWORK_LABEL` | `TN` | Network name shown in the network messages |
| `INDEXER_DB` | empty | The indexer's PostgreSQL database, as a `psql` connection string without the password. Set it to turn `tn-leader-alert` on |
| `INDEXER_DB_PASSWORD` | empty | Password of the database user |
| `LEADER_SENDERS` | empty | More sender ids that belong to the leader, in hex and separated by spaces, such as the leader key's address |
| `WATCH_URLS` | empty | Addresses for `tn-url-alert`, as `label=url` pairs separated by spaces, `label:status=url` for an answer other than 200, or `label@address=url` to ask one server |
| `WATCH_FAILS` | `3` | Failed checks in a row before the first message about an address |
| `STALL_MINUTES` | `10` | Minutes without a new block before the first alert, for the node, for the network and for `tn-leader-alert` |
| `REPEAT_MINUTES` | `60` | Minutes between repeats while a stall or an outage lasts |

## Test

`./node-health-alert.test.sh` runs the script against a local fake RPC server and a fake Telegram. It needs bash, python3 and curl.

`./leader-action-alert.test.sh` does the same for `tn-leader-alert` with a fake `psql`. With `PG_TEST_CONTAINER` set to the name of a running Postgres container, it also runs the SQL there.

`./url-alert.test.sh` does the same for `tn-url-alert` with a fake web server.
