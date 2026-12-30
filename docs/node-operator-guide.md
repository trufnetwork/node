# Node Operator Guide

This guide will walk you through the process of manually setting up and running a TRUF.NETWORK (TN) node. This is the advanced setup option that provides full control over your node configuration.

> **Looking for easier setup?** Consider our [AMI Deployment Guide](./ami-deployment-guide.md) for a 5-10 minute setup process, or check [all deployment options](./deployment-options.md) to choose the best method for your needs.

This guide provides detailed instructions for both Debian-based Linux (e.g., Ubuntu) and macOS. Please follow the steps corresponding to your operating system.

## Prerequisites

Before you begin, ensure you have the following installed.

### 1. Docker & Docker Compose

#### For Linux (Ubuntu/Debian)

These commands will install Docker and the Docker Compose plugin.

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg lsb-release build-essential
sudo mkdir -p /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
```

- After installation, enable and start Docker:

```bash
sudo systemctl enable docker
sudo systemctl start docker
```

- Add your user to the docker group to run Docker commands without sudo:

```bash
sudo usermod -aG docker $USER
newgrp docker
```

#### For macOS

1.  **Download and Install Docker Desktop**: Docker Desktop for Mac includes Docker Engine, the Docker CLI client, Docker Compose, and all other necessary components.
    - Download it from the official Docker website: [**Docker Desktop for Mac**](https://www.docker.com/products/docker-desktop)
2.  **Start Docker Desktop**: Launch the Docker Desktop application from your Applications folder. You should see a whale icon in your Mac's menu bar, indicating that Docker is running. No further setup is needed.

### 2. PostgreSQL Client

The PostgreSQL client (`psql`) is required for database operations, and the `pg_dump` utility, which is included in this installation, is required for state sync.

#### For Linux (Ubuntu/Debian)

```bash
sudo apt-get install -y postgresql-client-16 postgresql-16-repack
```

#### For macOS

You can install the PostgreSQL client using [Homebrew](https://brew.sh/). If you don't have Homebrew, install it first by following the instructions on their website.

```bash
brew install postgresql@16 pg_repack
```

To use it from any terminal, you may need to add it to your `PATH`. For `zsh` (the default in modern macOS):

```bash
# Apple Silicon (M1/M2) Macs:
echo 'export PATH="/opt/homebrew/opt/postgresql@16/bin:$PATH"' >> ~/.zshrc

# Intel Macs:
echo 'export PATH="/usr/local/opt/postgresql@16/bin:$PATH"' >> ~/.zshrc

# Apply changes
source ~/.zshrc
```

### 3. Go

#### For Linux (Ubuntu/Debian)

```bash
LATEST_GO_VERSION=$(curl -sSL https://go.dev/VERSION?m=text | head -n1)
echo "Installing ${LATEST_GO_VERSION}..."
curl -fsSL "https://go.dev/dl/${LATEST_GO_VERSION}.linux-amd64.tar.gz" \
  -o "${LATEST_GO_VERSION}.linux-amd64.tar.gz"
sudo rm -rf /usr/local/go
sudo tar -C /usr/local -xzf "${LATEST_GO_VERSION}.linux-amd64.tar.gz"
rm "${LATEST_GO_VERSION}.linux-amd64.tar.gz"
```

- After installation, add Go to your `PATH`:

```bash
grep -qxF 'export GOPATH=$HOME/go' ~/.bashrc \
  || echo 'export GOPATH=$HOME/go' >> ~/.bashrc
grep -qxF 'export PATH=$PATH:/usr/local/go/bin:$GOPATH/bin' ~/.bashrc \
  || echo 'export PATH=$PATH:/usr/local/go/bin:$GOPATH/bin' >> ~/.bashrc
```

- Reload your terminal:

```bash
source ~/.bashrc
```

#### For macOS

The simplest way to install Go on macOS is with Homebrew.

```bash
brew install go
```

This will automatically configure the necessary `PATH` environment variables.

### 4. Taskfile (go-task)

This tool is required to build the `kwild` binary from source. The command is the same for both Linux and macOS, and requires Go to be installed.

```bash
go install github.com/go-task/task/v3/cmd/task@latest
```

### 5. Kwild Binary

You have two options to get the `kwild` binary.

1.  **Download from Releases**:

    - Visit [TRUF.NETWORK Node Releases](https://github.com/trufnetwork/node/releases)
    - Download the latest release for your operating system and architecture (e.g., `..._linux_amd64.tar.gz` for Linux or `..._darwin_amd64.tar.gz` for macOS on Intel).
    - Extract the binary and move it to your system path:

    ```bash
    # Example for Linux:
    # tar -xzf tn_2.6.10_linux_amd64.tar.gz
    # sudo mv kwild /usr/local/bin/

    # Example for macOS Intel:
    # tar -xzf tn_2.6.10_darwin_amd64.tar.gz
    # sudo mv kwild /usr/local/bin/
    ```

2.  **Build from Source** (Recommended):

    Building from source is recommended because it ensures you have the latest features and security updates directly from the development branch. It also allows you to verify the code you're running and make any necessary customizations. Most importantly, building from source ensures the binary is compiled specifically for your machine's architecture and operating system, which can lead to better performance and compatibility.

    ```bash
    # Clone the repository
    git clone https://github.com/trufnetwork/node.git
    cd node
    # Pull latest changes to ensure we have the most up-to-date code
    git pull
    # Build the binary
    task build
    ```

    The built binary will be in the `.build` directory. Move it to your system path:

    ```bash
    sudo mv .build/kwild /usr/local/bin/
    sudo chmod +x /usr/local/bin/kwild
    ```

    For Linux users, apply new docker group:

    ```bash
    newgrp docker
    ```

### Verify Installation

Before you move forward to Node Setup, verify that everything installed correctly and is the right version.

```bash
docker --version
docker compose version
pg_dump --version
go version
task --version
kwild version
```

## Node setup

### 1. Clone TN Node Operator Repository

From your home directory, clone the TRUF.NETWORK node operator repository:

```bash
cd # Return to home directory if not already there
git clone https://github.com/trufnetwork/truf-node-operator.git
cd truf-node-operator
```

### 2. Generate Initial Configuration

Use `kwild` to create your initial configuration file. This command is the same for all operating systems.

```bash
kwild setup init \
  --genesis ./configs/network/v2/genesis.json \
  --root ./my-node-config \
  --p2p.bootnodes "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656,66a720f322c30018bebc0ee4efa013a8e5982ea75cea27453eaad5cc8bfc5435#ed25519@node-2.mainnet.truf.network:26656" \
  --state-sync.enable \
  --state-sync.trusted-providers "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656" \
  --rpc.private
```

These flags enable state sync for faster initial synchronization using snapshots from the specified trusted provider, and enable private RPC mode for enhanced security.

For detailed instructions on configuration options more relevant to a production setup, refer to our [Configuration Guide](https://github.com/trufnetwork/truf-node-operator/blob/main/docs/creating-config.md).

### 3. Set Up PostgreSQL

For a quick setup, run Kwil's pre-configured PostgreSQL Docker image. The command is the same for Linux and macOS. For macOS, ensure Docker Desktop is running.

```bash
docker run -d -p 127.0.0.1:5432:5432 --name tn-postgres \
    -e "POSTGRES_HOST_AUTH_METHOD=trust" \
    -v tn-pgdata:/var/lib/postgresql/data \
    --shm-size=1gb \
    ghcr.io/trufnetwork/kwil-postgres:latest
```

Then create the roles that `kwild` and the [vacuum extension](#vacuum-extension-tn_vacuum) connect as. Run this before you start `kwild`. It waits until Postgres takes TCP connections, which a new container does once it has finished setting up its database, and it is safe to run again.

```bash
until docker exec tn-postgres pg_isready -h 127.0.0.1 -U postgres -q; do sleep 1; done
curl -fsSL https://raw.githubusercontent.com/trufnetwork/node/main/deployments/postgres-roles.sql \
    | docker exec -i tn-postgres psql -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 --no-psqlrc
```

The script makes `kwild` a regular role that owns the `kwild` database, without superuser rights, and adds the `tn_repack` role that `tn_vacuum` runs `pg_repack` as. It also creates the few objects `kwild` needs that only a superuser may create: the publication `kwild` reads its changes from, the event trigger that gives its tables full replica identity, a second event trigger that does the same for the copy `pg_repack` makes of a table, and the `pg_repack` extension.

> **Warning**: Critical Security Requirements
>
> 1. The PostgreSQL database cluster should be dedicated to `kwild`, and should not be used for any other purpose. Keep `kwild` on the `kwild` role from the roles script rather than on a superuser such as `postgres`.
>
> 2. NEVER expose PostgreSQL port (5432) to the public internet. Always bind to localhost (127.0.0.1) as shown in the example above.

> **Securing PostgreSQL Port on Linux:**
>
> 1. Use UFW (Uncomplicated Firewall) to block port 5432:
>
>    ```bash
>    sudo ufw deny 5432/tcp
>    ```
>
> 2. Verify no external access to port 5432:
>    ```bash
>    sudo ss -tulpn | grep 5432
>    # Should only show 127.0.0.1:5432, not 0.0.0.0:5432
>    ```

The command above:

- `-v tn-pgdata:/var/lib/postgresql/data`: Creates a persistent volume named 'tn-pgdata' to store database data
- `--shm-size=1gb`: Allocates 1GB of shared memory for PostgreSQL operations (recommended for better performance)

### 4. Create background services for `kwild` and PostgreSQL

#### For Linux (using `systemd`)

```bash
# Create systemd service for kwild
sudo tee /etc/systemd/system/kwild.service << EOF
[Unit]
Description=TRUF.NETWORK Node Service
After=network.target tn-postgres.service
Requires=tn-postgres.service

[Service]
Type=simple
User=$USER
WorkingDirectory=$HOME/truf-node-operator
ExecStart=$(which kwild) start -r $HOME/truf-node-operator/my-node-config
Restart=always
RestartSec=10
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF
```

> **Note:** The paths in the service file above use `$HOME/truf-node-operator` as the base directory. Make sure to adjust this path according to where you cloned the repository.

```bash
# Create systemd service for PostgreSQL
sudo tee /etc/systemd/system/tn-postgres.service << EOF
[Unit]
Description=TRUF.NETWORK PostgreSQL Service
After=docker.service
Requires=docker.service

[Service]
Type=simple
User=$USER
ExecStart=docker start -a tn-postgres
ExecStop=docker stop tn-postgres
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
```

#### For macOS (using `launchd`)

On macOS, `launchd` is used instead of `systemd` to manage background services. The following steps will create services that start `kwild` and PostgreSQL automatically and keep them running. These services will be created for the current user.

> **Note on Mac Architecture:** The `PATH` environment variable in the `kwild` service file below is configured for Apple Silicon (M1/M2) Macs, where Homebrew installs to `/opt/homebrew`. If you are on an Intel-based Mac, Homebrew installs to `/usr/local`, and you will need to modify the `PATH` string inside the `com.trufnetwork.kwild.plist` file after creating it.
>
> **For Intel Macs**, change this line:
> `<string>/opt/homebrew/opt/postgresql@16/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string>`
> to:
> `<string>/usr/local/opt/postgresql@16/bin:/usr/local/bin:/usr/bin:/bin</string>`

> **Important for macOS Users:** The following commands create service files with absolute paths to your home directory. Before you proceed, please find your home directory path by running `echo $HOME` in your terminal. You will need to replace all instances of `{REPLACE_WITH_YOUR_HOME}` (including the curly braces) in the following scripts with the output of that command. For example, if `echo $HOME` returns `/Users/johndoe`, you would replace `{REPLACE_WITH_YOUR_HOME}` with `/Users/johndoe`.

**1. Create `kwild` Service**

This creates a `launchd` service file for the `kwild` node. It will be configured to restart automatically if it stops.

```bash
cat > ~/Library/LaunchAgents/com.trufnetwork.kwild.plist << EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.trufnetwork.kwild</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/local/bin/kwild</string>
        <string>start</string>
        <string>-r</string>
        <string>{REPLACE_WITH_YOUR_HOME}/truf-node-operator/my-node-config</string>
    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>/opt/homebrew/opt/postgresql@16/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string>
        <key>HOME</key>
        <string>{REPLACE_WITH_YOUR_HOME}</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>WorkingDirectory</key>
    <string>{REPLACE_WITH_YOUR_HOME}/truf-node-operator</string>
    <key>StandardOutPath</key>
    <string>{REPLACE_WITH_YOUR_HOME}/Library/Logs/kwild.log</string>
    <key>StandardErrorPath</key>
    <string>{REPLACE_WITH_YOUR_HOME}/Library/Logs/kwild.error.log</string>
</dict>
</plist>
EOF
```

**2. Create PostgreSQL Service**

This creates a `launchd` service file to manage the `tn-postgres` Docker container.

```bash
cat > ~/Library/LaunchAgents/com.trufnetwork.tn-postgres.plist << EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.trufnetwork.tn-postgres</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/local/bin/docker</string>
        <string>start</string>
        <string>-a</string>
        <string>tn-postgres</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>WorkingDirectory</key>
    <string>{REPLACE_WITH_YOUR_HOME}/truf-node-operator</string>
    <key>StandardOutPath</key>
    <string>{REPLACE_WITH_YOUR_HOME}/Library/Logs/tn-postgres.log</string>
    <key>StandardErrorPath</key>
    <string>{REPLACE_WITH_YOUR_HOME}/Library/Logs/tn-postgres.error.log</string>
</dict>
</plist>
EOF
```

> **Note:** For these services to work, Docker Desktop must be configured to start on login. You can enable this in Docker Desktop's settings (`Settings > General > Start Docker Desktop when you log in`).

### 5. Run TN Node

Before you proceed, ensure your firewall/security group allows incoming connections on:

**Required Ports:**
- **P2P port: 6600** (required for two-way node communication)
- **RPC port: 8484** (needed if running a public node for user queries)

**Optional Ports:**
- **MCP port: 8000** (only if using AI integration)

> **Important**: Port 6600 enables two-way P2P communication. Without it open, your node can still sync (by connecting outbound to other nodes), but other nodes cannot connect to you. Opening this port helps network health by allowing your node to accept incoming peer connections.

#### For Linux

```bash
sudo systemctl daemon-reload
sudo systemctl enable tn-postgres
sudo systemctl enable kwild
sudo systemctl start tn-postgres
sudo systemctl start kwild
```

**Security Warning**: It is recommended to not expose port 5432 publicly in production environments.

#### For macOS

Load the services to enable them to start automatically, then start them manually for the first time.

```bash
launchctl load ~/Library/LaunchAgents/com.trufnetwork.tn-postgres.plist
launchctl start com.trufnetwork.tn-postgres

launchctl load ~/Library/LaunchAgents/com.trufnetwork.kwild.plist
launchctl start com.trufnetwork.kwild
```

### 6. Verify Node Synchronization

To become a validator, ensure your node is fully synced with the network:

Use this command to check node sync status. Look for `syncing: false` in the output, and check that your `best_block_height` is close to the current network height.

```bash
kwild admin status
```

> **Note**: If you see the error `dial unix /tmp/kwild.socket: connect: connection refused`, this is normal during:
>
> - Initial database setup
> - Database restoration
> - State sync operations
>
> The service will become available once these operations complete. You can monitor the progress using:
>
> **For Linux:**
>
> ```bash
> sudo journalctl -u kwild -f
> ```
>
> **For macOS:**
>
> ```bash
> # View kwild logs in real-time
> tail -f ~/Library/Logs/kwild.log
>
> # View kwild error logs in real-time
> tail -f ~/Library/Logs/kwild.error.log
>
> # View last 100 lines of kwild logs
> tail -n 100 ~/Library/Logs/kwild.log
>
> # View PostgreSQL logs in real-time
> tail -f ~/Library/Logs/tn-postgres.log
> ```

### Cache Extension (tn_cache)

The `tn_cache` extension stores the results of expensive stream queries on your node, so that deep composed streams are faster to read. It is off by default and affects only your node.

> **Note:** Use it on v2.6.10 or later. Keep it off on older releases.

**Quick enable**

Add this section to `config.toml`, with the streams you want to cache. Write addresses in lowercase. This example refreshes the AI Index and its child streams every hour:

```toml
[extensions.tn_cache]
enabled = "true"
streams_inline = '''
[
  {
    "data_provider": "0x4710a8d8f0d845da110086812a32de6d90d7ff5c",
    "stream_id": "stai0000000000000000000000000000",
    "cron_schedule": "0 * * * *",
    "include_children": true
  }
]
'''
```

After editing `config.toml`, restart `kwild` for the change to take effect. Once the node is synced and the first refresh is done, its log says `cache scheduler started`.

A query uses the cache only when it sets `use_cache` to `true`, and its answer is then as old as the last refresh. A query that sets `frozen_at` is always computed, and so is an index query with a `base_time` you did not configure.

To turn the cache off, remove the whole `[extensions.tn_cache]` section and restart `kwild`.

For all options, metrics and troubleshooting, see the full documentation:

[extensions/tn_cache/README.md](../extensions/tn_cache/README.md)

### Vacuum Extension (tn_vacuum)

The `tn_vacuum` extension provides **automated database maintenance** through periodic vacuuming operations. It helps reclaim disk space and optimize database performance by removing dead tuples using `pg_repack`.

> **Note:** If you're using the official TrufNetwork node image, `pg_repack` is already included. For custom installations, see the installation guide in the extension documentation.

`tn_vacuum` runs `pg_repack` as the `tn_repack` role that the [roles script](#3-set-up-postgresql) creates, because the `kwild` role may not use `pg_repack` itself.

**Quick enable**

```toml
[extensions.tn_vacuum]
enabled = "true"
block_interval = "50000"  # runs vacuum every 50k blocks
```

After editing `config.toml`, restart `kwild` for the change to take effect.

For tuning guidance, metrics, and troubleshooting, see the full documentation:

[extensions/tn_vacuum/README.md](../extensions/tn_vacuum/README.md)

### 7. Become a Validator (Optional)

To upgrade your node to a validator:

1. Ensure your node is fully synced with the network.
2. Submit a validator join request:

   ```bash
   kwild validators join
   ```

3. Wait for approval from existing validators. You can check your join request status with:

   ```bash
   kwild validators list-join-requests
   ```

Existing validators must approve your request. For each existing validator needed to approve:

```bash
kwild validators approve <your-node-id>
```

The node ID format for validator operations is: `<public key>#<key type>`. For example:

```bash
kwild validators approve 03dbe22b9922b5c0f8f60c230446feaa1c132a93caa9dae83b5d4fab16c3404a22#secp256k1
```

You can find your node's public key and key type by running:

```bash
kwild key info --key-file ./my-node-config/nodekey.json
```

Note: If you used a different directory name during setup (not `./my-node-config`), replace the path with your actual node configuration directory path.

You can always reach out to the community for help with the validator process.

### 8. Submit Your Node to Available Node List (Optional)

To help others discover your node:

1. Fork the TN repository.
2. Add your node information to the `configs/network/available_nodes.json` file.
3. Submit a Pull Request with your changes.

We'll review and merge your PR to include your node in the network's seed list.

## Network Configuration Files

Essential network configuration files are located in the `configs/network/` directory:

- `v2/genesis.json`: The network's genesis file.
- `v2/network-nodes.csv`: List of available nodes for peer discovery.

When setting up your node, refer to these files for network-specific parameters and peer information.

## Node ID Format

Node IDs in TRUF.NETWORK follow the format: `<public key>#<key type>@<IP address>:<port>`

You can find your node ID by running:

```bash
kwild key info -o ./my-node-config/nodekey.json
```

note: You can also access the user address, public / private key for defining your genesis file.

## Additional Resources

- [Quick Installation Guide](https://github.com/trufnetwork/truf-node-operator/blob/main/docs/installation-guide.md) - Step-by-step commands for a fresh server setup
- [Kwil Documentation](https://docs.kwil.com)
- [Production Network Deployment Guide](https://docs.kwil.com/docs/node/production)

For further assistance, join our [Discord community](https://discord.com/invite/5AMCBYxfW4) or open an issue on our [GitHub repository](https://github.com/trufnetwork/truf-node-operator/issues).

Welcome to the TRUF.NETWORK! Your participation helps build a more robust and decentralized data infrastructure.

## Troubleshooting

### Installing `pg_dump` for Snapshots

To enable state sync functionality, you'll need `pg_dump` installed. Here's how to install it:

For Ubuntu/Debian:

```bash
sudo apt-get update
sudo apt-get install postgresql-client-16 postgresql-16-repack
```

For CentOS/RHEL:

```bash
sudo yum install postgresql16 pg_repack_16
```

For macOS (using Homebrew):

```bash
brew install postgresql@16 pg_repack
```

Verify the installation:

```bash
pg_dump --version
```

**Security Warning**: It is recommended to not expose port 5432 publicly in production environments.

### Upgrading the PostgreSQL Image

Some `kwild` upgrades ship alongside a new `kwil-postgres` image. The `:latest` tag is **not** auto-pulled — Docker keeps using the image you originally pulled, and a plain `docker run` reuses the cached one. To force a re-check against the registry, add `--pull always` to `docker run` (or run an explicit `docker pull` first). If a node upgrade fails to start because of a Postgres version or setting mismatch, recreate the container with the latest image as shown below.

#### For Linux

```bash
# Stop kwild first so it releases the database connection
sudo systemctl stop kwild

# Stop and remove the old container — KEEP the volume, your data lives there
docker stop tn-postgres
docker rm tn-postgres

# Recreate the container with --pull always so Docker fetches the newest
# :latest from the registry (the SAME volume name keeps your data)
docker run -d --pull always -p 127.0.0.1:5432:5432 --name tn-postgres \
    -e "POSTGRES_HOST_AUTH_METHOD=trust" \
    -v tn-pgdata:/var/lib/postgresql/data \
    --shm-size=1gb \
    ghcr.io/trufnetwork/kwil-postgres:latest

# Start kwild back up
sudo systemctl start kwild
```

#### For macOS

```bash
# Stop kwild first so it releases the database connection
launchctl stop com.trufnetwork.kwild

# Stop and remove the old container — KEEP the volume, your data lives there
docker stop tn-postgres
docker rm tn-postgres

# Recreate the container with --pull always so Docker fetches the newest
# :latest from the registry (the SAME volume name keeps your data)
docker run -d --pull always -p 127.0.0.1:5432:5432 --name tn-postgres \
    -e "POSTGRES_HOST_AUTH_METHOD=trust" \
    -v tn-pgdata:/var/lib/postgresql/data \
    --shm-size=1gb \
    ghcr.io/trufnetwork/kwil-postgres:latest

# Start kwild back up
launchctl start com.trufnetwork.kwild
```

### Moving an Existing Node Off the Superuser Role

A node set up before the [roles script](#3-set-up-postgresql) existed connects as a `kwild` role that is a superuser. After upgrading to a release that ships the script, stop `kwild`, run the script as shown in [Set Up PostgreSQL](#3-set-up-postgresql), and start `kwild` again. The script leaves the node's data as it is: it turns the `kwild` role into a regular role, gives the publication, the event triggers and the `pg_repack` extension to the `postgres` superuser, and lets only `tn_repack` use `pg_repack`.

If you drop or reset the node's database, run the script again before starting `kwild`. It creates the `kwild` database if it is missing. The `kwild` role may not create databases, so run `kwild setup reset` with `--user postgres`.

### Missing Logs on Linux (`journalctl` shows no entries)

If you're running `kwild` as a `systemd` service but encounter the following when checking logs:

```bash
sudo journalctl -u kwild -n 100
# Output:
# No journal files were found.
# -- No entries --
````

This usually means that your system is not configured to persist logs by default. This behavior is common on some cloud images or **non-LTS Ubuntu releases** such as Ubuntu 24.10 (oracular), which may skip creating the persistent journal directory `/var/log/journal`.

#### ✅ Solution: Enable persistent logging

1. **Configure journald to use persistent storage**:

```bash
sudo nano /etc/systemd/journald.conf
```

Add or uncomment the following line under the `[Journal]` section:

```
Storage=persistent
```
2. **Restart the journald service** to apply the change:

```bash
sudo systemctl restart systemd-journald
```

3. **(Optional)** If logs still do not appear, create the persistent log directory manually:

```bash
sudo mkdir -p /var/log/journal
sudo systemd-tmpfiles --create --prefix /var/log/journal
sudo systemctl restart systemd-journald
```

4. **Restart the kwild service** so its output is reattached to the journal:

```bash
sudo systemctl restart kwild
```

Once complete, you should be able to view `kwild` logs with:

```bash
sudo journalctl -u kwild -n 100
```

This setup ensures that logs are written to disk and available after reboot.

## Viewing Logs and Status

### For Linux

Use this command to view node logs in real-time

```bash
sudo journalctl -u kwild -f
```

This command will provide last 100 lines of logs

```bash
sudo journalctl -u kwild -n 100
```

To view logs with precise timestamp use

```bash
sudo journalctl -u kwild -f --output=short-precise
```

Use this command to check service status

```bash
sudo systemctl status kwild
```

### For macOS

On macOS, with our service configuration, logs are written to dedicated log files, making them easy to access and monitor.

To view `kwild` logs in real-time:

```bash
# View kwild logs in real-time
tail -f ~/Library/Logs/kwild.log

# View kwild error logs in real-time
tail -f ~/Library/Logs/kwild.error.log

# View last 100 lines of kwild logs
tail -n 100 ~/Library/Logs/kwild.log

# View PostgreSQL logs in real-time
tail -f ~/Library/Logs/tn-postgres.log
```

To check the status of the services (a non-zero status in the second column may indicate an issue):

```bash
# Check kwild service (PID, Status, Label)
launchctl list | grep com.trufnetwork.kwild

# Check postgres service
launchctl list | grep com.trufnetwork.tn-postgres
```

#### Understanding launchctl Output Format

The `launchctl list` command shows three columns:

- **Process ID (PID)**: Shows the process ID if the service is running, or "-" if not running
- **Exit Code**: Shows the exit code if the service has stopped (0 indicates successful termination)
- **Label**: The service identifier

Expected output when services are running properly:

```12345   0   com.trufnetwork.kwild
12346   0   com.trufnetwork.tn-postgres
```

If a service is not running, you'll see:

```
-       0   com.trufnetwork.kwild
```

### Network Connection Issues

If you see peer disconnection messages like `[WRN] PEERS: Failed to get peers from ...: failed to read and decode peers: stream reset` or `[INF] PEERS: Disconnected from peer ...` in your logs, this usually indicates VPN or firewall issues. Try disabling your VPN temporarily or check your firewall settings to resolve connectivity problems.

## Docker Container Status

To check the status of your Docker containers:

```bash
docker ps
```

## PostgreSQL Logs

To view PostgreSQL container logs:

```bash
docker logs tn-postgres
```

## Accessing PostgreSQL

To access the PostgreSQL database directly:

```bash
# Using the Docker container
docker exec -it tn-postgres psql -U postgres -d kwild
```

Common useful PostgreSQL commands:

```sql
-- List all databases
\l

-- Connect to kwild database
\c kwild

-- Exit psql
\q
```

## System Boot Logs

To view logs since the last system boot:

```bash
sudo journalctl -u kwild -b
```

## Resetting Your Node Instance

Sometimes you may need to reset your node to sync from a specific point or recover from an inconsistent state. This is different from a complete removal - you preserve your configuration but reset the blockchain data.

### When to Reset Your Node

- Network fork or critical incident requiring new genesis (follow the [Node Upgrade Guide](node-upgrade-guide.md#network-fork-recovery) if you intend to create a fork)
- Database corruption or inconsistent state
- Joining the network from a specific block height
- Following network recovery procedures

### Reset Procedure

1. **Stop and disable services**:
   ```bash
   # For Linux
   sudo systemctl stop kwild tn-postgres
   sudo systemctl disable kwild tn-postgres
   sudo systemctl daemon-reload
   
   # For macOS
   launchctl stop com.trufnetwork.kwild
   launchctl stop com.trufnetwork.tn-postgres
   ```

2. **Backup node identity and configuration** (to preserve them):
   ```bash
   # Create backup directory
   mkdir -p ~/truf-node-operator/backup-reset
   
   # Backup nodekey to preserve node identity
   cp ~/truf-node-operator/my-node-config/nodekey.json ~/truf-node-operator/backup-reset/
   
   # Backup config.toml if you want to preserve custom settings (optional)
   cp ~/truf-node-operator/my-node-config/config.toml ~/truf-node-operator/backup-reset/
   ```

3. **Remove PostgreSQL data and node configuration**:
   ```bash
   # Remove Docker resources
   docker stop tn-postgres
   docker rm tn-postgres
   docker volume rm tn-pgdata
   
   # Remove entire node configuration directory
   rm -rf ~/truf-node-operator/my-node-config
   ```

4. **Regenerate node configuration**:
   ```bash
   # Pull latest changes (for network forks)
   cd ~/truf-node-operator
   git pull
   
   # Reinitialize configuration
   kwild setup init \
     --genesis ./configs/network/v2/genesis.json \
     --root ./my-node-config \
     --p2p.bootnodes "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656,66a720f322c30018bebc0ee4efa013a8e5982ea75cea27453eaad5cc8bfc5435#ed25519@node-2.mainnet.truf.network:26656" \
     --state-sync.enable \
     --state-sync.trusted-providers "1fb91e9aa09d0e4467e1c42883a7ea7e89aaf8dfe3ccec1990096e058907f7e9#ed25519@node-1.mainnet.truf.network:26656" \
     --rpc.private
   ```

   > **Note**: 
    - If you are also using a new snapshot, you'll need to update the `genesis_state` parameter in the `config.toml` file to point to the new snapshot.
    - `p2p.bootnodes`, will define peer nodes, if you have none then please delete from command
    - `trusted-providers`, will define the main provider of the distributed data, if you are the provider, then please delete from command

5. **Update kwild binary** *(optional but recommended)*:
   ```bash
   # Option 1: Download latest release
   curl -L "https://github.com/trufnetwork/node/releases/latest/download/tn_<VERSION>_linux_amd64.tar.gz" \
       -o kwild.tgz
   tar -xzf kwild.tgz kwild
   sudo mv kwild /usr/local/bin/kwild
   sudo chmod +x /usr/local/bin/kwild
   
   # Option 2: Build from source
   cd ~/node # assuming you cloned the node repository here, please adjust if different
   git pull && task build
   sudo mv .build/kwild /usr/local/bin/kwild
   sudo chmod +x /usr/local/bin/kwild
   
   # Verify version: "Version:" shows the TN release, for example 2.6.10
   kwild version
   ```

   A binary that prints `Version: 0.10.1` (kwil-db's version) was built before TN releases carried their own version. See [Check the version](node-upgrade-guide.md#3-install-the-latest-kwild-binary) in the upgrade guide for what the output shows and how to read the release of a node that runs in Docker.

6. **Restore node identity and custom configuration** *(optional)*:
   
   > **Note**: Skip this step if you want to start with a completely fresh node identity and default configuration. Only restore if you need to preserve your existing validator status or custom settings.
   
   ```bash
   # Restore nodekey to preserve node identity
   cp ~/truf-node-operator/backup-reset/nodekey.json ~/truf-node-operator/my-node-config/
   
   # Restore config.toml if you want to keep custom settings (optional)
   cp ~/truf-node-operator/backup-reset/config.toml ~/truf-node-operator/my-node-config/
   ```

7. **Recreate PostgreSQL**:
   ```bash
   docker run -d -p 127.0.0.1:5432:5432 --name tn-postgres \
       -e "POSTGRES_HOST_AUTH_METHOD=trust" \
       -v tn-pgdata:/var/lib/postgresql/data \
       --shm-size=1gb \
      ghcr.io/trufnetwork/kwil-postgres:latest
   ```

8. **Set up the database roles again**:

   The new database comes from the image's init script, which makes `kwild` a superuser again. Run the roles script from [Set Up PostgreSQL](#3-set-up-postgresql) before `kwild` starts:
   ```bash
   until docker exec tn-postgres pg_isready -h 127.0.0.1 -U postgres -q; do sleep 1; done
   curl -fsSL https://raw.githubusercontent.com/trufnetwork/node/main/deployments/postgres-roles.sql \
       | docker exec -i tn-postgres psql -h 127.0.0.1 -U postgres -v ON_ERROR_STOP=1 --no-psqlrc
   ```

9. **Re-enable and start services**:
   ```bash
   # For Linux
   sudo systemctl enable tn-postgres kwild
   sudo systemctl start tn-postgres
   sudo systemctl start kwild
   
   # For macOS
   launchctl start com.trufnetwork.tn-postgres
   launchctl start com.trufnetwork.kwild
   ```

10. **Monitor synchronization**:
    ```bash
    kwild admin status
    ```
    Wait for `syncing: false` and ensure your `best_block_height` is advancing.

### Important Notes

- This process preserves your node identity (nodekey.json) and configuration files
- Your validator status (if applicable) is preserved
- The node will resync from the genesis block specified in the new genesis.json
- State sync (if enabled in your config) allows fast resynchronization
- For critical network incidents, always check the [Node Upgrade Guide](node-upgrade-guide.md#breaking-changes--migrations) for specific instructions

## Clean Removal

> **Warning**: The following steps will completely remove your node setup, including all data and configuration. This is irreversible and should only be done if:
>
> - You need to start fresh due to configuration issues
> - You're moving to a different server
> - You're troubleshooting persistent problems that require a clean slate
>
> Make sure to backup any important data before proceeding.

### For Linux

```bash
# Stop and remove services
sudo systemctl stop kwild tn-postgres
sudo systemctl disable kwild tn-postgres
sudo rm /etc/systemd/system/kwild.service /etc/systemd/system/tn-postgres.service
sudo systemctl daemon-reload

# Remove Docker resources
docker stop tn-postgres
docker rm tn-postgres
docker volume rm tn-pgdata

# Remove node configuration (optional - only if you want to regenerate nodekey)
# This will create a new node identity on next init
rm -rf $HOME/truf-node-operator/my-node-config
```

### For macOS

```bash
launchctl unload ~/Library/LaunchAgents/com.trufnetwork.kwild.plist
launchctl unload ~/Library/LaunchAgents/com.trufnetwork.tn-postgres.plist

rm ~/Library/LaunchAgents/com.trufnetwork.kwild.plist
rm ~/Library/LaunchAgents/com.trufnetwork.tn-postgres.plist

rm -f ~/Library/Logs/kwild.log
rm -f ~/Library/Logs/kwild.error.log
rm -f ~/Library/Logs/tn-postgres.log
rm -f ~/Library/Logs/tn-postgres.error.log

docker stop tn-postgres
docker rm tn-postgres
docker volume rm tn-pgdata

# Remove node configuration (optional - only if you want to regenerate nodekey)
# This will create a new node identity on next init
rm -rf $HOME/truf-node-operator/my-node-config
```

## Security Recommendations

We've enabled RPC private mode in the init command above to prevent arbitrary SQL executions. This reduces the risk of unintended SQL-based DoS attacks without enabling unauthorized writes.

If you need to modify this setting, edit your `config.toml`:

```toml
[rpc]

# Enforce data privacy: authenticate JSON-RPC call requests using challenge-based
# authentication. the node will only accept JSON-RPC requests that has a valid signed
# challenge response. This also disables ad hoc queries, and no raw transaction retrieval.
private = true
```

For more details, see the [Kwil Private RPC documentation](http://docs.kwil.com/docs/node/private-rpc).
