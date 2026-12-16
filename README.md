# ansible_pull_ha

Delivers the off-site HA failover setup for the home lab. Runs **after** the main
`ansible_pull` repo (own cron entry, `40 */6 * * *`, installed by `tasks/schedule.yml`).

What it protects today: **Authentik (CT 112) + Booklore/BookOrbit (CT 104)**, as one group that fails
over and back together. Design, diagrams, revert steps: Joplin note *Off-site Proxmox Node Plan 2026-12-14*.

## What it installs

| Host role | Where | What |
|---|---|---|
| `offsite` | off-site Proxmox node | `/usr/local/sbin/ha-failover` (controller), `/etc/ha-failover/services.toml`, 3 systemd timers, sanoid/syncoid, ARC cap, optional dnsmasq, controller SSH key |
| `home_pve` | Blazewake, computron | `hafailover` user, limited sudoers, key in `authorized_keys`, sshd drop-in `61-hafailover.conf` |

Roles come from `vars/main.yml` (`ha_roles`: hostname -> role). Other hosts: the play does nothing.
It never touches michel, other users, other keys, or the main repo's `sshd_config`.

## Bootstrap (once)

1. Install Proxmox on the off-site box (standalone, ZFS pools `Storage` and `Bulk`), onboard it with the main repo.
2. In this repo set the off-site hostname in `vars/main.yml`, fill every `CHANGE_ME` in `files/services.toml`.
3. `vars/vault.yml` (committed, **ansible-vault encrypted** with the shared vault password) holds every key and secret:
   PushOver token/user, optional Kuma push URL, and the controller's SSH key pair. To (re)create or edit it:
   ```
   ansible-vault edit --vault-password-file /home/michel/.vault_pass.txt vars/vault.yml
   ```
   (`vars/vault.yml.example` shows the variables. Never commit it unencrypted.)
4. On the off-site node (vault key already at `/home/michel/.vault_pass.txt`):
   ```
   apt install -y git ansible
   ansible-pull -U https://github.com/MichelfrancisBustillos/ansible_pull_ha.git -C main \
     --vault-password-file /home/michel/.vault_pass.txt
   ```
   The play writes the key to `/root/.ssh/ha-failover`, PushOver creds to `/etc/ha-failover/secrets.env` (0600),
   and enables the timers. Home hosts get the public key from the same vault on their next pull.
5. `ha-failover notify-test`, then `ha-failover onboard bookorbit authentik` and `... booklore`.

## Add another service

Edit **only** `files/services.toml`: add a `[group.<name>.ct.<ct>]` block (or a new group), commit, wait for the pull
(or run the play), then `ha-failover onboard <group> <ct>`. Add the Caddy `ha_proxy` block for its hostname.
Anything that must start together and share auth belongs in the same group.

## Operations

```
ha-failover status            # state of every group
ha-failover pause <group>     # stop automatic actions (do this before maintenance at either site)
ha-failover resume <group>
ha-failover failover <group>  # manual, only from HOME_ACTIVE
ha-failover failback <group>  # manual, only from OFFSITE_ACTIVE
ha-failover setmode <group> HOME_ACTIVE|OFFSITE_ACTIVE|ERROR   # recovery after manual repair
journalctl -u ha-failover-tick -u ha-failover-sync -f
```

PushOver fires on: failover/failback start, finish and abort; ERROR (priority 2); failover veto; replication failing
(2nd failed run in a row, reminder every 6 h, recovery notice); replication stale (> `sync_stale_min`); standby config drift.

## Revoking access (revert the home side)

On each home host: `userdel -r hafailover; rm /etc/sudoers.d/hafailover /etc/ssh/sshd_config.d/61-hafailover.conf; systemctl reload ssh`.
Rotate by editing the vault (new key pair) and re-running the play. Remove the roles from `vars/main.yml` so the play stops recreating them.
Off-site: `systemctl disable --now ha-failover-{tick,sync,daily}.timer`, remove the cron entry `ansible-pull-ha`.

## Tests

`sudo python3 tests/test_dryrun.py -v` (Linux; stubs ssh/pct/zfs/syncoid/rsync, fake health endpoints, no real hosts).
Does **not** exercise real ZFS/PVE/syncoid behavior; do the drills in the Joplin note before relying on it.
