# Deploying the server

One Linux host, Docker Compose, three containers: `db` (PostgreSQL), `server` and `caddy` (HTTPS with Let's Encrypt). Only ports 80 and 443 are open to the outside.

## You need

- a Linux host with Docker (Compose v2), `git` and `make`
- 2 GB of RAM, or 1 GB plus a 2 GB swap file, to build the image
- a domain whose A record points to the host, for example `lists.example.org`
- ports 80 and 443 (TCP and UDP) open

HTTPS is required: browsers allow service workers only on secure pages.

## Set up

```sh
git clone https://github.com/StanislavSizhuk/crdtsim_go.git
cd crdtsim_go
cp deploy/.env.example deploy/.env    # set DOMAIN and ACME_EMAIL
make deploy-secret
make deploy-image
make deploy-up
```

`DOMAIN` is the domain without `https://`. `ACME_EMAIL` is where Let's Encrypt sends notices.

`make deploy-secret` creates a random database password in `deploy/secrets/db_password`. Keep a copy: the database remembers the password from the first start, so a new one will not work.

## Check

```sh
make deploy-ps
curl -fsS https://lists.example.org/healthz
```

All three services should be `healthy` and the second command should print `ok`. The first start can take a minute.

Create the first admin, then sign in at `https://<DOMAIN>` and add users and pages there:

```sh
make deploy-admin LOGIN=admin
```

## Commands

| Command | What it does |
|---|---|
| `make deploy-ps` | show service status |
| `make deploy-logs` | show logs, `SERVICE=server` for one service |
| `make deploy-down` | stop the stack, data is kept |
| `make deploy-up` | start the stack |
| `make deploy-backup` | dump the database to `deploy/backups/` |
| `make deploy-restore F=<file>` | restore the database from a dump |
| `make deploy-update` | back up, pull, rebuild, restart |
| `make deploy-smoke` | test the deploy files on a throwaway stack |

Never run `docker compose down -v`: it deletes the database and the certificates.

## Backups

`make deploy-backup` writes `deploy/backups/crdt-<UTC time>.dump` and keeps the 14 newest. The dumps hold password hashes, so keep them private and copy them to another machine too.

To run it every night at 03:00, add this with `crontab -e`:

```cron
0 3 * * * cd /home/deploy/crdtsim_go && make deploy-backup >> deploy/backups/cron.log 2>&1
```

`make deploy-restore F=<file>` saves the current database as `pre-restore-<time>.dump` and then replaces it with the dump. Anything changed after the dump was made is lost.

## Problems

- **HTTPS does not answer.** Run `make deploy-logs SERVICE=caddy`. Usually the DNS record does not point to the host yet, or port 80 or 443 is closed.
- **`server` is not healthy.** Run `make deploy-logs SERVICE=server`. A database login error means `deploy/secrets/db_password` was changed after the first start. Put the original file back.
- **The build runs out of memory.** Add a swap file.
- **`make deploy-update` stops at `git pull`.** There are local changes in the checkout. Revert them and run it again.
