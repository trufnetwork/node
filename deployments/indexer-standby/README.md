# Standby for the mainnet indexer

A second server that answers mainnet `/v0` and `/v1` while the main indexer server cannot. It has its own copy of the
database and keeps it current by reading the chain from node V1. The main server reads V0. Testnet has no standby.

| | Main server | Standby |
|---|---|---|
| Private address | 172.31.7.71 | 172.31.7.80 |
| Reads | V0 | V1, `http://172.31.6.128:8484` |
| Serves | mainnet and testnet | mainnet |

## Files

Both servers keep the same files in `/home/ec2-user/indexer`: those of `../indexer` and `../indexer-api`, and the
programs `kwil-indexer` and `kwil-indexer-api`. The main server still runs an older `indexer-compose.yaml`. Before the
new one goes there, give it the `.env` from the end of this page, or Postgres starts an empty database. Until then a new
Caddy container on the main server orders a new certificate. The standby takes these from this folder instead:

- `Caddyfile` and `networks.json`. Do not add `metadata_writes` to this `networks.json`: an edit saved on the standby
  never reaches the main server.
- `standby.yaml`, next to `indexer-compose.yaml`.
- `.env`, with these lines:

  ```
  COMPOSE_FILE=indexer-compose.yaml:standby.yaml
  NODE_RPC_ENDPOINT=http://172.31.6.128:8484
  POSTGRES_VOLUME=/data/postgres
  ```

`api-compose.yaml` also names the Docker network of testnet. An empty one is enough: `docker network create testnet-network`.

## Daily metadata refresh

Both indexer servers keep the mainnet stream metadata current with `tn-metadata-sync`, which runs
`kwil-indexer metadata-sync` and then `kwil-indexer curated-copy --refuse-empty`, each in its own memory-capped,
ephemeral container outside `serve`. It reads `TRUFSCAN_PG` from the root-only `trufscan-source.env` and the node
from `NODE_RPC_ENDPOINT` in this server's `.env`. A timer runs it once a day, staggered so the two servers never
read trufscan's database at the same time: the main server at `03:00 UTC`, this one at `05:00 UTC`.

Install it on this server from the repository root:

```bash
sudo install -m 755 deployments/indexer/metadata-daily-sync.sh /usr/local/bin/tn-metadata-sync
sudo install -m 644 deployments/indexer/tn-metadata-sync.service /etc/systemd/system/
sudo install -m 644 deployments/indexer-standby/tn-metadata-sync.timer /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now tn-metadata-sync.timer
systemctl list-timers tn-metadata-sync.timer
```

Each step is tried a second time when it fails. A run exits non-zero when `metadata-sync` or `curated-copy` fails
twice, so an alert can watch `tn-metadata-sync.service`. The copy is skipped whenever the sync did not succeed. The
first run by hand, stopping the job and taking `metadata` out again work as on the main server, see
[Indexer metadata refresh](../infra/README.md#indexer-metadata-refresh).

## How visitors move

`mainnet-indexer.infra.truf.network` leads to the main server while its health check passes, and to the standby while
it does not. API Gateway sends `/v0` to that name, and `api.trufscan.io` is a CNAME to it. The check passes when
`/v0/prediction-market/open-interest` holds `"stale":false` (data at most 15 minutes old) and
`https://api.trufscan.io/mainnet/v1/capabilities` answers 200 on the main server. Visitors go back by themselves when
both are true again. An answer with the header `X-Indexer: standby` came from the standby.

Four Route 53 health checks do this: `indexer-main-v0`, `indexer-main-v1`, `indexer-standby`, and `indexer-main`, which
needs the first two. They ask from three AWS regions only, because the open interest page costs the main server about
0.25 seconds of CPU per call. This shows where visitors are now, `X-Indexer: standby` or nothing for the main server:

```bash
curl -s -o /dev/null -D - http://mainnet-indexer.infra.truf.network/v0/chain/block | grep -i x-indexer
```

`tn-url-alert` on V1 watches the main server by its address, and on V0 the standby. A move of a few minutes gives no
message. What the messages mean:

- `main-server-v0` or `main-server-v1`: visitors are on the standby, or will be soon. Only the message about the
  certificate is different. Route 53 does not look at certificates, so visitors stay. Repair the renewal, or hold them
  on the standby.
- `standby-v0` or `standby-v1`: the standby is off, its data is old, or its certificate ends. Route 53 only checks that
  the standby answers, so hold the visitors on the main server until the message that it answers again.

Before longer work on either server, hold the visitors on the other one:

```bash
aws route53 update-health-check --health-check-id <id of indexer-main> --health-threshold 3   # hold on the standby
aws route53 update-health-check --health-check-id <id of indexer-main> --health-threshold 0   # hold on the main server
aws route53 update-health-check --health-check-id <id of indexer-main> --health-threshold 2   # automatic again
```

A client that keeps calling `/v1` stays on its open connection until an answer fails. After a hold, wait a minute, then
close these connections on the server you are leaving:
`docker exec indexer-indexer-caddy-1 caddy reload --force --config /etc/caddy/Caddyfile`.

While visitors are on the standby, it passes `/testnet/*` to the main server, where all testnet visitors then share one
rate limit.

A deploy of the stack `TN-From-Config-prod-Stack` can point API Gateway back at `inner-indexer`. `/v0` then works, but
it no longer moves. Check the integration after each deploy of that stack.

## Set up the server

A t3a.medium with Amazon Linux 2023, a 40 GB gp3 disk, the private address 172.31.7.80 and an Elastic IP, in the
subnet of the main server. Ports 80 and 443 are open to everyone. V1 accepts it on port 8484.

1. On the new server:

   ```bash
   sudo dnf install -y docker && sudo systemctl enable --now docker && sudo usermod -aG docker ec2-user
   sudo mkdir -p /usr/local/lib/docker/cli-plugins /data/postgres /home/ec2-user/indexer
   docker network create testnet-network   # after a new login
   ```

2. Put the files listed above in `/home/ec2-user/indexer`, except `api-compose.yaml` and `networks.json`. Then let the
   new server accept SSH from 172.31.7.71, and copy the images and programs from the main server, connected with `ssh -A`:

   ```bash
   docker save postgres:17 caddy:latest indexer-indexer | ssh ec2-user@172.31.7.80 docker load
   sudo tar -cf - -C / home/ec2-user/indexer/kwil-indexer home/ec2-user/indexer/kwil-indexer-api \
     usr/local/lib/docker/cli-plugins/docker-compose | ssh ec2-user@172.31.7.80 'sudo tar -xf - -C /'
   ```

3. Copy the database: steps 2 and 3 of [Copy the database again](#copy-the-database-again).
4. Start `/v1` from a copy of `../indexer-api` that has this folder's `networks.json`, as in
   [Indexer v1 API Config](../infra/README.md#indexer-v1-api-config).
5. The main server needs the `Caddyfile` of `../indexer` first, because it passes the certificate questions on. Then
   `docker compose up -d` starts Caddy here, and it orders the certificate. Let's Encrypt gives out five a week for this
   name, to both servers together, so make the first try with this line in the `issuer acme` block:
   `dir https://acme-staging-v02.api.letsencrypt.org/directory`. When that works, remove the line and run
   `docker compose up -d --force-recreate indexer-caddy`, which orders the real certificate.

## Changes and releases

A new program goes to the main server first and to the standby one working day later, so that a bad release is never
on both. A fix for a fault that both have goes to both the same day. Changes of `credentials.json`, a key, a compose
file or `networks.json` go to both. Compare with `sha256sum kwil-indexer kwil-indexer-api`.

A changed `Caddyfile` needs no new container. Keep a copy of the old one and write into the file that is there
(`cat new > Caddyfile`), because the container does not see a file that replaces it. Then load it:
`docker exec indexer-indexer-caddy-1 caddy reload --config /etc/caddy/Caddyfile`. If that fails, write the old text
back, or Caddy does not start the next time.

## Copy the database again

Needed when the standby was off for more than a few days, or when its log says that order events were lost. The nodes
keep order events for 172,800 blocks, about 23 days. The copy holds both databases and the settings, and the main server
keeps running. Both servers must have the same `postgres:17` image (`docker image inspect postgres:17 --format '{{.Id}}'`).

1. Hold the visitors on the main server. On the standby, in `/home/ec2-user/indexer`: `docker compose stop && docker stop indexer-api`, then
   `sudo find /data/postgres -mindepth 1 -delete`. Caddy stays off until the last step, so no visitor sees old data.
2. Let the standby accept SSH from 172.31.7.71. Then on the main server, connected with `ssh -A`:

   ```bash
   PG="docker exec indexer-indexer-postgres-1"
   $PG psql -U postgres -c "ALTER SYSTEM SET wal_keep_size='2GB'" -c "SELECT pg_reload_conf()"
   $PG pg_basebackup -U postgres -D - -Ft -X fetch -c fast --max-rate=15M |
     ssh ec2-user@172.31.7.80 'sudo tar -xf - --numeric-owner -C /data/postgres'
   $PG psql -U postgres -c "ALTER SYSTEM RESET wal_keep_size" -c "SELECT pg_reload_conf()"
   ```

3. On the standby, go on only if the first command says `backup successfully verified`:

   ```bash
   docker run --rm -v /data/postgres:/d postgres:17 pg_verifybackup /d
   docker compose up -d indexer-postgres indexer
   docker compose exec indexer-postgres psql -U postgres -c "ALTER SYSTEM RESET wal_keep_size" -c "SELECT pg_reload_conf()"
   ```

4. When `curl -s localhost:1337/v0/prediction-market/open-interest` holds `"stale":false`:
   `docker start indexer-api && docker compose up -d`. Then close SSH from the main server again, and set the check back
   to automatic.

To copy the other way, after the main server was away for more than 23 days, hold the visitors on the standby and swap
the two addresses. First give the main server a `.env` with `COMPOSE_FILE=indexer-compose.yaml`,
`NODE_RPC_ENDPOINT=http://node-1.infra.truf.network:8484` and `POSTGRES_VOLUME=/data/postgres`. Without them these
commands fail or start an empty database. Testnet `/v1` is off during the copy.
