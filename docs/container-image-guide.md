# TN Node Container Quickstart

Run the TRUF.NETWORK node container with Docker Compose while keeping the standard operator layout for data and configuration.

> **Heads up**
> The default quickstart relies on the container’s auto-initialization, which generates a brand-new genesis and starts an isolated network. Follow the optional pre-population section (or mount existing config) before the first run if you need to join an established network instead of bootstrapping a fresh one.

## Prerequisites
- Docker Engine 24+ with the `docker compose` plugin.
- Pull access to `ghcr.io/trufnetwork/node` and `ghcr.io/trufnetwork/kwil-postgres`.
- Optional: the [`kwild` CLI](https://github.com/trufnetwork/node/releases) if you want to pre-populate configuration files instead of using the container’s auto-initialization path.

## 1. Prepare the workspace
```bash
mkdir -p ~/truf-node/tn_data
cd ~/truf-node
```
The `tn_data` directory becomes the bind mount that stores keys, logs, and the blockstore on the host so they persist across container rebuilds.

## 2. Save the Compose stack
Create `docker-compose.yml` in `~/truf-node` using the minimal stack below.

<details>
<summary>Minimal docker-compose.yml</summary>

```yaml
services:
  postgres:
    image: ghcr.io/trufnetwork/kwil-postgres:latest
    restart: unless-stopped
    environment:
      POSTGRES_HOST_AUTH_METHOD: trust
    volumes:
      # this creates a host directory named pg-data in the current workspace
      - ./pg-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 5s
      retries: 5

  # creates the Postgres roles the node connects as. It runs before the node on every start,
  # once Postgres takes TCP connections
  postgres-roles:
    image: ghcr.io/trufnetwork/node:${TN_NODE_TAG:?set TN_NODE_TAG in .env to a release tag}
    entrypoint: ["sh", "-c", "for i in $$(seq 60); do pg_isready --host=postgres --username=postgres --quiet && break; sleep 1; done; exec psql --host=postgres --username=postgres --no-psqlrc --set=ON_ERROR_STOP=1 --file=/app/postgres-roles.sql"]
    restart: "no"
    depends_on:
      postgres:
        condition: service_healthy

  tn-node:
    image: ghcr.io/trufnetwork/node:${TN_NODE_TAG:?set TN_NODE_TAG in .env to a release tag}
    restart: unless-stopped
    depends_on:
      postgres:
        condition: service_healthy
      postgres-roles:
        condition: service_completed_successfully
    environment:
      KWILD_DB_HOST: postgres
      KWILD_DB_PORT: 5432
      SETUP_CHAIN_ID: ${SETUP_CHAIN_ID:-truflation-dev}
      SETUP_DB_OWNER: ${SETUP_DB_OWNER:-}
    volumes:
      # this creates a host directory named tn_data in the current workspace, or reuses your pre-generated config if it exists
      - ./tn_data:/root/.kwild
    ports:
      - "8484:8484"   # JSON-RPC
      - "6600:6600" # P2P
```

</details>

Compose automatically loads variables from a `.env` file in the same directory. Set `TN_NODE_TAG` to the release you want to run, a tag from the [release page](https://github.com/trufnetwork/node/releases). The stack does not start without it. Each release image is tagged with and without the leading `v` (`v2.6.10` and `2.6.10`). Optionally pre-fill auto-setup values:

```dotenv
TN_NODE_TAG=v2.6.10
SETUP_CHAIN_ID=truflation-dev
# Leave empty to let the container derive the owner from the generated node key
SETUP_DB_OWNER=
```

## 3. Launch the services
```bash
docker compose up -d
docker compose ps
```
The node waits for Postgres to pass its health check and for `postgres-roles` to finish before it starts. `postgres-roles` runs the image's `/app/postgres-roles.sql`, which sets up the `kwild` role the node connects as, without superuser rights, and the `tn_repack` role that `tn_vacuum` runs `pg_repack` as. Use the bind mount (`~/truf-node/tn_data`) to inspect the generated config, keys, and logs.

### Verify the node
```bash
curl http://localhost:8484/api/v1/health
docker compose logs -f tn-node
```

## Optional: Pre-populate the configuration
If you need this container to join an existing network (mainnet/testnet/devnet), generate `config.toml`, `genesis.json`, and keys ahead of time so the container skips auto-initialization.

1. Clone the operator repository (once):
   ```bash
   git clone https://github.com/trufnetwork/truf-node-operator.git ~/truf-node-operator
   ```
2. Install or download the matching `kwild` release binary and add it to your `PATH`.
3. Generate the config with the official genesis (adjust flags as needed for your environment, just like the [Node Operator Guide](node-operator-guide.md)):
   ```bash
   kwild setup init \
     --genesis ~/truf-node-operator/configs/network/v2/genesis.json \
     --root    ~/truf-node/tn_data \
     --p2p.bootnodes "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656,66a720f322c30018bebc0ee4efa013a8e5982ea75cea27453eaad5cc8bfc5435#ed25519@node-2.mainnet.truf.network:26656" \
     --state-sync.enable \
     --state-sync.trusted-providers "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656" \
     --rpc.private
   ```
4. Update the generated database host so it matches the Compose service name. Open `~/truf-node/tn_data/config.toml` and set:
   ```toml
   [db]
   host = 'postgres'
   ```
   (This ensures the node reaches the Postgres container without relying on environment overrides.)

The next `docker compose up -d` start reuses this configuration instead of triggering auto-setup.

### Relying on auto-generation
For throwaway networks you can skip the steps above. Leave `SETUP_DB_OWNER` blank to let the container derive an identifier from the generated node key. Override `SETUP_CHAIN_ID` and `SETUP_DB_OWNER` in `.env` only when you want deterministic values for the generated genesis.

## Maintenance tips
- Back up the `~/truf-node/tn_data` directory; it contains the node identity, admin certificates, and blockstore.
- To rotate configuration, stop the stack, edit files under `~/truf-node/tn_data`, then start the stack again. The entrypoint leaves existing files untouched.
- To upgrade, set `TN_NODE_TAG` in `.env` to the new release, then run `docker compose pull tn-node postgres-roles` and `docker compose up -d`. Compose recreates the containers whose image changed. When a release is required by a block, upgrade before that block; see [Required In-Place Upgrade](node-upgrade-guide.md#required-in-place-upgrade).
- Testing a new image? Set `TN_NODE_TAG` to the candidate tag and point the compose stack at a fresh host directory so you can diff auto-generated config before promoting it to production.
