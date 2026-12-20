#!/usr/bin/env python3
"""ha-failover: off-site failover controller. Runs as root on the off-site Proxmox node.

  tick                  health checks + state machine        (timer, every 1 min)
  sync                  replicate home -> off-site           (timer, every 5 min)
  status                show every group
  drift | prune         daily housekeeping (standby config drift, old snapshots)
  failover G | failback G | pause G | resume G | setmode G MODE
  onboard G CT          seed a standby CT from its home CT
  reconf G CT           rewrite a stopped standby CT's config from services.toml (after changing ip4/bridge/mounts)
  notify-test           send a test PushOver message

Single config file: /etc/ha-failover/services.toml (rendered by ansible_pull_ha).
"""
import fcntl
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import tomllib
import traceback
import urllib.parse
import urllib.request
from pathlib import Path

CONF = Path(os.environ.get("HA_CONF", "/etc/ha-failover/services.toml"))
ENV = Path(os.environ.get("HA_ENV", "/etc/ha-failover/secrets.env"))
KUMA = Path(os.environ.get("HA_KUMA", "/etc/ha-failover/kuma_push_url"))
STATE = Path(os.environ.get("HA_STATE", "/var/lib/ha-failover"))
RUN = Path(os.environ.get("HA_RUN", "/run"))
PROM = Path(os.environ.get("HA_PROM", "/var/lib/prometheus/node-exporter/ha_failover.prom"))
PVE_LXC = Path(os.environ.get("HA_PVE_LXC", "/etc/pve/lxc"))
MODES = ["HOME_ACTIVE", "OFFSITE_ACTIVE", "FAILING_OVER", "FAILING_BACK", "ERROR"]
RP = "sudo -n /usr/sbin/pct"
RSYNC_OK = (0, 24)          # 24 = source files vanished mid-transfer
SSH_UNREACHABLE = (255, 124)  # ssh connection error / our timeout


class Skip(Exception):
    """Another run holds the group lock."""


def log(m):
    print(f"{time.strftime('%F %T')} {m}", flush=True)


def load_env():
    if ENV.exists():
        for line in ENV.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def run(cmd, timeout=60, pidfile=None):
    """Run cmd; on timeout kill its whole process group. Returns (rc, output)."""
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                             text=True, start_new_session=True)
    except OSError as e:
        return 127, str(e)
    if pidfile:
        Path(pidfile).write_text(str(p.pid))
    try:
        out, _ = p.communicate(timeout=timeout)
        return p.returncode, out.strip()
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        p.communicate()
        return 124, "timeout"
    finally:
        if pidfile:
            Path(pidfile).unlink(missing_ok=True)


def ssh(cfg, node, remote, timeout=30):
    g = cfg["global"]
    return run(["ssh", "-i", g["ssh_key"], "-o", "BatchMode=yes", "-o", "ConnectTimeout=5",
                "-o", "StrictHostKeyChecking=accept-new", f"{g['ssh_user']}@{node}", remote], timeout)


def http_ok(url, t=5):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ha-failover"})  # Cloudflare 1010 blocks Python-urllib
        with urllib.request.urlopen(req, timeout=t) as r:
            return r.status < 400
    except Exception:
        return False


def internet_ok(cfg):
    for h in cfg["global"]["internet_probes"]:
        try:
            socket.create_connection((h, 443), 3).close()
            return True
        except OSError:
            pass
    return False


def notify(cfg, title, msg, prio=0):
    log(f"NOTIFY[{prio}] {title}: {msg}")
    tok, usr = os.environ.get("PUSHOVER_TOKEN"), os.environ.get("PUSHOVER_USER")
    if not (tok and usr):
        return
    d = {"token": tok, "user": usr, "title": title, "message": msg, "priority": prio,
         "html": 1, "url": cfg["global"]["joplin_url"], "url_title": "Runbook (Joplin)",
         "sound": "siren" if prio >= 1 else "pushover"}
    if prio == 2:
        d.update(retry=60, expire=3600)
    try:
        urllib.request.urlopen("https://api.pushover.net/1/messages.json",
                               urllib.parse.urlencode(d).encode(), timeout=10)
    except Exception as e:
        log(f"pushover failed: {e}")


def st_load(name):
    s = {"mode": "HOME_ACTIVE", "fails": 0, "stable": 0, "failback_after": 0,
         "paused": False, "veto": False, "nag": 0}
    p = STATE / f"{name}.json"
    if p.exists():
        s.update(json.loads(p.read_text()))
    return s


def st_save(name, s):
    STATE.mkdir(parents=True, exist_ok=True)
    (STATE / f"{name}.json").write_text(json.dumps(s))


class Lock:
    def __init__(self, name, wait=0):
        self.name, self.wait = name, wait

    def __enter__(self):
        self.f = open(RUN / f"ha-failover-{self.name}.lock", "w")
        end = time.time() + self.wait
        while True:
            try:
                fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return self
            except OSError:
                if time.time() >= end:
                    raise Skip(f"{self.name}: busy")
                time.sleep(2)

    def __exit__(self, *a):
        self.f.close()


def syncpid_file(name):
    return RUN / f"ha-failover-{name}.syncpid"


def abort_sync(name):
    pf = syncpid_file(name)
    if pf.exists():
        try:
            os.killpg(int(pf.read_text()), signal.SIGKILL)
        except (ProcessLookupError, ValueError, PermissionError):
            pass


def cts(g):
    return [(n, g["ct"][n]) for n in g["order"]]


def datasets_from(text):
    out = []
    for line in text.splitlines():
        m = re.match(r"(?:rootfs|mp\d+):\s*([^/,:\s]+):(subvol-[^,]+)", line)
        if m:
            out.append(f"{m[1]}/{m[2]}")      # PVE storage id == ZFS pool name ("Storage")
    return out


def datasets(ct):
    return datasets_from((PVE_LXC / f"{ct['vmid']}.conf").read_text())


# ---- CT control ---------------------------------------------------------------------
def home_status(cfg, ct):
    """'running' | 'stopped' | 'error' (reachable, command failed) | None (unreachable)."""
    rc, out = ssh(cfg, ct["home_node"], f"{RP} status {ct['vmid']}")
    if rc in SSH_UNREACHABLE:
        return None
    if rc != 0 or not out:
        log(f"CT {ct['vmid']}: status command failed on {ct['home_node']}: {out[-200:]}")
        return "error"
    return out.split()[-1]


def home_do(cfg, ct, what):                    # start | shutdown
    extra = " --timeout 30 --forceStop 1" if what == "shutdown" else ""
    return ssh(cfg, ct["home_node"], f"{RP} {what} {ct['vmid']}{extra}", 120)


def off_status(ct):
    rc, out = run(["pct", "status", str(ct["vmid"])])
    return out.split()[-1] if rc == 0 and out else None


def off_start(ct):
    for ds in datasets(ct):
        run(["zfs", "set", "readonly=off", ds])
    if off_status(ct) == "running":
        return True
    return run(["pct", "start", str(ct["vmid"])], 120)[0] == 0


def off_stop(ct):
    run(["pct", "shutdown", str(ct["vmid"]), "--timeout", "60", "--forceStop", "1"], 150)


def edge_start(cfg, g):
    """Optional off-site edge CT (Caddy + cloudflared). It must only run while off-site serves:
    Cloudflare would otherwise send half the visitors to a connector whose upstreams are stopped."""
    vmid = g.get("edge_vmid")
    if not vmid or off_status({"vmid": vmid}) == "running":
        return
    if run(["pct", "start", str(vmid)], 120)[0] != 0:
        notify(cfg, "Off-site edge did not start", f"CT {vmid} (Caddy/cloudflared) failed to start. Off-site is up but not reachable from the internet.", 1)


def edge_stop(g):
    vmid = g.get("edge_vmid")
    if vmid and off_status({"vmid": vmid}) == "running":
        off_stop({"vmid": vmid})


def off_readonly(ct):
    for ds in datasets(ct):
        run(["zfs", "set", "readonly=on", ds])


# ---- data sync ----------------------------------------------------------------------
def sync_ct(cfg, ct, direction, timeout, pidfile=None):
    g = cfg["global"]
    remote = f"{g['ssh_user']}@{ct['home_node']}"
    try:
        dss = datasets(ct)
    except OSError as e:                       # standby CT not onboarded yet
        return False, f"CT {ct['vmid']}: {e}"
    for ds in dss:
        src, dst = (f"{remote}:{ds}", ds) if direction == "pull" else (ds, f"{remote}:{ds}")
        rc, out = run(["syncoid", "--sshkey", g["ssh_key"], "--sshoption=StrictHostKeyChecking=accept-new", "--quiet", src, dst], timeout, pidfile)
        if rc:
            return False, f"{ds}: {out[-300:]}"
    return True, ""


def sync_files(cfg, group, direction, timeout=900, pidfile=None):
    g = cfg["global"]
    rsh = f"ssh -i {g['ssh_key']} -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=accept-new"
    for f in group.get("files", []):
        if ssh(cfg, f["host"], f"mountpoint -q {f['mount_check']}")[0]:
            return False, f"{f['host']}: {f['mount_check']} is not mounted"
        remote = f"{g['ssh_user']}@{f['host']}:{f['src']}"
        if direction == "pull":    # home is authoritative
            cmd = ["rsync", "-rltp", "--chmod=Dugo=rwx,Fugo=rw", "--delete-delay",
                   "--max-delete=500", "--timeout=120", "-e", rsh, remote, f["dst"]]
        else:                      # failback: only newer files go home, nothing is deleted
            cmd = ["rsync", "-rlt", "--update", "--timeout=120", "-e", rsh, f["dst"], remote]
        rc, out = run(cmd, timeout, pidfile)
        if rc not in RSYNC_OK:
            return False, out[-300:]
    return True, ""


def sync_report(cfg, name, kind, ok, err=""):
    """PushOver on the 2nd failure in a row, a reminder every 6 h, and on recovery."""
    p = STATE / f"{name}.syncfail.json"
    d = json.loads(p.read_text()) if p.exists() else {}
    k = d.setdefault(kind, {"n": 0, "last": 0})
    if ok:
        if k["n"] >= 2:
            notify(cfg, f"Replication recovered: {name}", f"{kind} sync works again after {k['n']} failed runs.", 0)
        k.update(n=0, last=0)
    else:
        k["n"] += 1
        if k["n"] == 2 or (k["n"] > 2 and time.time() - k["last"] >= 6 * 3600):
            notify(cfg, f"REPLICATION FAILING: {name} ({kind})",
                   f"{k['n']} failed runs in a row. Last error: {err[-300:]}", 1)
            k["last"] = time.time()
    STATE.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(d))


def check_stale(cfg, name, s):
    """Replication that silently stopped (e.g. home unhealthy, timer dead) is also an alert."""
    if s["mode"] != "HOME_ACTIVE" or s["paused"]:
        return
    p = STATE / f"{name}.sync"
    if not p.exists():
        return                                          # not synced yet (before first sync)
    age = time.time() - float(p.read_text())
    sp = STATE / f"{name}.stale.json"
    d = json.loads(sp.read_text()) if sp.exists() else {"notified": 0}
    limit = cfg["global"]["sync_stale_min"] * 60
    if age > limit:
        if time.time() - d["notified"] >= 6 * 3600:
            notify(cfg, f"REPLICATION STALE: {name}",
                   f"No successful replication for {int(age // 60)} min. Standby copy is getting old.", 1)
            d["notified"] = time.time()
    elif d["notified"]:
        notify(cfg, f"Replication fresh again: {name}", "Standby copy is current.", 0)
        d["notified"] = 0
    sp.write_text(json.dumps(d))


def wait_healthy(urls, timeout):
    end = time.time() + timeout
    while time.time() < end:
        if all(http_ok(u) for u in urls):
            return True
        time.sleep(5)
    return False


# ---- transitions --------------------------------------------------------------------
def do_failover(cfg, name, g, s, why):
    abort_sync(name)
    with Lock(name, wait=60):
        s["mode"] = "FAILING_OVER"
        st_save(name, s)
        notify(cfg, f"FAILOVER started: {name}",
               f"{why}. Starting the off-site copy; it becomes primary. Est. 2-5 min, brief outage.", 1)
        reach = False
        for _, ct in reversed(cts(g)):                   # fence home, best effort
            hs = home_status(cfg, ct)
            reach = reach or hs is not None
            if hs == "running":
                home_do(cfg, ct, "shutdown")
        if reach:                                        # home stopped: one last delta
            for _, ct in cts(g):
                sync_ct(cfg, ct, "pull", 120)
        ok = all([off_start(ct) for _, ct in cts(g)])    # starts every CT, in order
        ok = ok and wait_healthy([ct["offsite_health"] for _, ct in cts(g)],
                                 cfg["global"]["start_timeout_s"])
        if ok:
            edge_start(cfg, g)
        s.update(mode="OFFSITE_ACTIVE" if ok else "ERROR", fails=0, stable=0)
        st_save(name, s)
        if ok:
            notify(cfg, f"FAILOVER complete: {name}",
                   "Off-site is serving. Home stays fenced; automatic failback once home is stable.", 1)
        else:
            notify(cfg, f"FAILOVER FAILED: {name}",
                   "Off-site copy did not become healthy. Manual action needed. See ha-failover.py status.", 2)


def do_failback(cfg, name, g, s):
    abort_sync(name)
    with Lock(name, wait=60):
        s["mode"] = "FAILING_BACK"
        st_save(name, s)
        notify(cfg, f"FAILBACK started: {name}",
               "Home is back. Resyncing data home, then cutover. Est. 5-15 min, 1-3 min outage.", 1)

        def back_to_offsite(why):
            for _, ct in reversed(cts(g)):
                if home_status(cfg, ct) == "running":
                    home_do(cfg, ct, "shutdown")
            for _, ct in cts(g):
                off_start(ct)
            edge_start(cfg, g)
            s.update(mode="OFFSITE_ACTIVE", stable=0, failback_after=time.time() + 3600)
            st_save(name, s)
            notify(cfg, f"FAILBACK aborted: {name}", f"{why}. Off-site is serving again; retry in 1 h.", 1)

        for _, ct in cts(g):                             # live pass, off-site keeps serving
            ok, err = sync_ct(cfg, ct, "push", 1800)
            if not ok:
                return back_to_offsite(f"resync failed: {err}")
        ok, err = sync_files(cfg, g, "push")
        if not ok:
            return back_to_offsite(f"file resync failed: {err}")
        edge_stop(g)                                     # home connectors take over before the standbys stop
        for _, ct in reversed(cts(g)):                   # cutover: stop off-site, final delta
            off_stop(ct)
        for _, ct in cts(g):
            ok, err = sync_ct(cfg, ct, "push", 1800)
            if not ok:
                return back_to_offsite(f"final resync failed: {err}")
        ok, err = sync_files(cfg, g, "push")
        if not ok:
            return back_to_offsite(f"final file resync failed: {err}")
        for _, ct in cts(g):
            off_readonly(ct)
        for _, ct in cts(g):
            home_do(cfg, ct, "start")
        if not wait_healthy([ct["home_health"] for _, ct in cts(g)], cfg["global"]["start_timeout_s"]):
            return back_to_offsite("home did not become healthy")
        s.update(mode="HOME_ACTIVE", fails=0, stable=0)
        st_save(name, s)
        notify(cfg, f"FAILBACK complete: {name}", "Home is primary again; off-site standby is stopped and read-only.", 1)


# ---- per-minute logic ---------------------------------------------------------------
def home_active(cfg, name, g, s):
    gl = cfg["global"]
    if all(http_ok(ct["home_health"]) for _, ct in cts(g)):
        s.update(fails=0, veto=False)
        return
    reach = False
    for _, ct in cts(g):                                 # onboot=0 at home: we start what is stopped
        hs = home_status(cfg, ct)
        reach = reach or hs is not None
        if hs == "stopped":
            home_do(cfg, ct, "start")
    s["fails"] += 1
    if s["fails"] < gl["fail_threshold_min"]:
        return
    if not reach and gl.get("heartbeat_url") and http_ok(gl["heartbeat_url"]):
        if not s["veto"]:
            notify(cfg, f"Failover vetoed: {name}",
                   "Home unreachable over Tailscale but the heartbeat answers. Treating as a link problem.", 1)
            s["veto"] = True
        return
    do_failover(cfg, name, g, s, f"home unhealthy for {s['fails']} min")


def offsite_active(cfg, name, g, s):
    gl = cfg["global"]
    for _, ct in cts(g):                                 # keep the off-site copy up (host reboots)
        if off_status(ct) != "running":
            off_start(ct)
    edge_start(cfg, g)
    reach = True
    for _, ct in cts(g):
        hs = home_status(cfg, ct)
        if hs is None:
            reach = False
        elif hs == "running":                            # home must not serve while off-site is active
            home_do(cfg, ct, "shutdown")
    s["stable"] = s["stable"] + 1 if reach else 0
    if s["stable"] >= gl["failback_stable_min"] and time.time() >= s["failback_after"]:
        do_failback(cfg, name, g, s)


def tick_group(cfg, name, g):
    s = st_load(name)
    if s["paused"]:
        return s
    m = s["mode"]
    if m == "ERROR":
        if time.time() - s["nag"] > 3600:
            notify(cfg, f"ha-failover ERROR: {name}", "Group is in ERROR. Manual action needed.", 2)
            s["nag"] = time.time()
    elif m == "FAILING_OVER":
        do_failover(cfg, name, g, s, "resuming interrupted failover")
    elif m == "FAILING_BACK":
        do_failback(cfg, name, g, s)
    elif not internet_ok(cfg):
        log(f"{name}: off-site has no internet, blind, doing nothing")
    elif m == "HOME_ACTIVE":
        home_active(cfg, name, g, s)
        check_stale(cfg, name, s)
    elif m == "OFFSITE_ACTIVE":
        offsite_active(cfg, name, g, s)
    st_save(name, s)
    return s


def write_metrics(cfg, states):
    out = ["# TYPE ha_failover_mode gauge"]
    for n, s in states.items():
        out.append(f'ha_failover_mode{{group="{n}"}} {MODES.index(s["mode"])}')
    out.append("# TYPE ha_failover_last_tick_timestamp_seconds gauge")
    out.append(f"ha_failover_last_tick_timestamp_seconds {int(time.time())}")
    out.append("# TYPE ha_failover_last_sync_timestamp_seconds gauge")
    for n in cfg["group"]:
        p = STATE / f"{n}.sync"
        ts = int(float(p.read_text())) if p.exists() else 0
        out.append(f'ha_failover_last_sync_timestamp_seconds{{group="{n}"}} {ts}')
    PROM.parent.mkdir(parents=True, exist_ok=True)
    tmp = PROM.with_suffix(".tmp")
    tmp.write_text("\n".join(out) + "\n")
    tmp.replace(PROM)


def cmd_tick(cfg):
    states = {}
    for name, g in cfg["group"].items():
        try:
            states[name] = tick_group(cfg, name, g)
        except Skip as e:
            log(str(e))
            states[name] = st_load(name)
        except Exception:                                # never let one group stop the others
            log(traceback.format_exc())
            states[name] = st_load(name)
            ep = STATE / f"{name}.exc"
            if not ep.exists() or time.time() - float(ep.read_text()) > 3600:
                notify(cfg, f"ha-failover exception: {name}", "tick raised an exception. See journalctl -u ha-failover-tick.", 1)
                ep.write_text(str(time.time()))
    write_metrics(cfg, states)
    if KUMA.exists():
        try:
            urllib.request.urlopen(urllib.request.Request(KUMA.read_text().strip() + "?status=up&msg=tick", headers={"User-Agent": "ha-failover"}), timeout=10)  # Cloudflare 1010 blocks the default Python UA
        except Exception as e:
            log(f"kuma push failed: {e}")


def cmd_sync(cfg):
    gl = cfg["global"]
    for name, g in cfg["group"].items():
        s = st_load(name)
        if s["mode"] != "HOME_ACTIVE" or s["paused"]:
            continue
        if not all(http_ok(ct["home_health"]) for _, ct in cts(g)):
            log(f"{name}: home unhealthy, not replicating from it")
            continue
        missing = [ct["vmid"] for _, ct in cts(g) if not (PVE_LXC / f"{ct['vmid']}.conf").exists()]
        if missing:
            log(f"{name}: standby CT(s) {missing} not onboarded yet, skipping sync")
            continue
        pf = syncpid_file(name)
        try:
            with Lock(name):
                good = True
                for _, ct in cts(g):
                    ok, err = sync_ct(cfg, ct, "pull", gl["dataset_sync_timeout_s"], pf)
                    if not ok:
                        log(f"{name}: dataset sync failed: {err}")
                        sync_report(cfg, name, "datasets", False, err)
                        good = False
                        break
                if good:
                    STATE.mkdir(parents=True, exist_ok=True)
                    (STATE / f"{name}.sync").write_text(str(time.time()))
                    sync_report(cfg, name, "datasets", True)
                fp = STATE / f"{name}.files"
                last = float(fp.read_text()) if fp.exists() else 0
                if g.get("files") and time.time() - last >= gl["file_sync_min"] * 60:
                    ok, err = sync_files(cfg, g, "pull", gl["file_sync_timeout_s"], pf)
                    if ok:
                        fp.write_text(str(time.time()))
                    else:
                        log(f"{name}: file sync failed: {err}")
                    sync_report(cfg, name, "files", ok, err)
        except Skip as e:
            log(str(e))


def cmd_status(cfg):
    for name, g in cfg["group"].items():
        s = st_load(name)
        print(f"== {name}: {s['mode']} paused={s['paused']} fails={s['fails']} stable={s['stable']}")
        for n, ct in cts(g):
            print(f"   {n} (CT {ct['vmid']}): home={'ok' if http_ok(ct['home_health']) else 'DOWN'} "
                  f"offsite={'ok' if http_ok(ct['offsite_health']) else 'down'} "
                  f"offsite_ct={off_status(ct)} home_ct={home_status(cfg, ct)}")


def cmd_manual(cfg, cmd, name):
    g, s = cfg["group"][name], st_load(name)
    if cmd == "pause":
        s["paused"] = True
    elif cmd == "resume":
        s["paused"] = False
    elif cmd == "failover":
        if s["mode"] != "HOME_ACTIVE":
            sys.exit(f"mode is {s['mode']}, expected HOME_ACTIVE")
        return do_failover(cfg, name, g, s, "manual failover")
    elif cmd == "failback":
        if s["mode"] != "OFFSITE_ACTIVE":
            sys.exit(f"mode is {s['mode']}, expected OFFSITE_ACTIVE")
        return do_failback(cfg, name, g, s)
    st_save(name, s)


def standby_conf(cfg, home_text, ct):
    """Turn the home CT's `pct config` output into the off-site standby config."""
    gl, out = cfg["global"], []
    for line in home_text.splitlines():
        if line.startswith("["):                         # snapshot sections
            break
        k = line.split(":", 1)[0]
        if k in ("digest", "meta", "parent", "lock", "snaptime", "onboot", "description"):
            continue
        if re.fullmatch(r"mp\d+", k) and line.split(":", 1)[1].strip().startswith("/"):
            continue                                      # host bind mounts: replaced by ct["mounts"]
        if re.fullmatch(r"net\d+", k):
            h = hashlib.sha1(f"{ct['vmid']}-{k}".encode()).digest()[:3]
            line = re.sub(r"hwaddr=[0-9A-Fa-f:]+", "hwaddr=BC:24:11:" + ":".join(f"{b:02X}" for b in h), line)
            line = re.sub(r"bridge=[^,]+", f"bridge={gl['offsite_bridge']}", line)
            line = re.sub(r",tag=\d+", "", line)
            if gl.get("offsite_vlan_tag"):
                line += f",tag={gl['offsite_vlan_tag']}"
            if k == "net0" and ct.get("ip4"):
                line = line.replace("ip=dhcp", f"ip={ct['ip4']},gw={ct['gw4']}")
        if k == "nameserver" and gl.get("offsite_nameserver"):
            line = f"nameserver: {gl['offsite_nameserver']}"
        out.append(line)
    out.append("onboot: 0")
    out += ct.get("mounts", [])
    return "\n".join(out) + "\n"


def cmd_onboard(cfg, name, ctname):
    g = cfg["global"]
    ct = cfg["group"][name]["ct"][ctname]
    target = PVE_LXC / f"{ct['vmid']}.conf"
    if target.exists():
        sys.exit(f"CT {ct['vmid']} already exists on this node")
    rc, txt = ssh(cfg, ct["home_node"], f"{RP} config {ct['vmid']}")
    if rc:
        sys.exit(f"cannot read home config: {txt}")
    conf = standby_conf(cfg, txt, ct)
    for ds in datasets_from(conf):
        log(f"seeding {ds} (full send, can take a while)")
        rc, out = run(["syncoid", "--sshkey", g["ssh_key"], "--sshoption=StrictHostKeyChecking=accept-new",
                       f"{g['ssh_user']}@{ct['home_node']}:{ds}", ds], 6 * 3600)
        print(out)
        if rc:
            sys.exit("seed failed")
        for p in ("acltype", "xattr", "refquota"):
            rc, v = ssh(cfg, ct["home_node"], f"sudo -n /usr/sbin/zfs get -H -o value {p} {ds}")
            if rc == 0 and v:
                run(["zfs", "set", f"{p}={v}", ds])
        run(["zfs", "set", "readonly=on", ds])
    target.write_text(conf)
    log(f"standby CT {ct['vmid']} written. Review: pct config {ct['vmid']}. Do NOT start it while home is active.")


def cmd_reconf(cfg, name, ctname):
    ct = cfg["group"][name]["ct"][ctname]
    target = PVE_LXC / f"{ct['vmid']}.conf"
    if not target.exists():
        sys.exit(f"CT {ct['vmid']} is not onboarded; use onboard")
    if st_load(name)["mode"] != "HOME_ACTIVE":
        sys.exit(f"{name} is not HOME_ACTIVE; refusing to touch a standby that may be running")
    rc, txt = ssh(cfg, ct["home_node"], f"{RP} config {ct['vmid']}")
    if rc:
        sys.exit(f"cannot read home config: {txt}")
    target.write_text(standby_conf(cfg, txt, ct))
    log(f"standby CT {ct['vmid']} config rewritten from {CONF}")


def cmd_drift(cfg):
    for grp in cfg["group"].values():
        for _, ct in cts(grp):
            rc, txt = ssh(cfg, ct["home_node"], f"{RP} config {ct['vmid']}")
            lp = PVE_LXC / f"{ct['vmid']}.conf"
            if rc or not lp.exists():
                continue
            want = {x for x in standby_conf(cfg, txt, ct).splitlines() if not x.startswith("#")}
            have = {x for x in lp.read_text().splitlines() if not x.startswith("#")}
            if want != have:
                d = sorted(want ^ have)[:8]
                notify(cfg, f"Standby config drift: CT {ct['vmid']}", "Differences:<br>" + "<br>".join(d), 0)


def cmd_prune(cfg, keep=48):
    for g in cfg["group"].values():
        for _, ct in cts(g):
            for ds in datasets(ct):
                rc, out = run(["zfs", "list", "-H", "-t", "snapshot", "-d", "1", "-o", "name", "-s", "creation", ds])
                snaps = [x for x in out.splitlines() if "@syncoid_" in x]
                for sn in snaps[:-keep]:
                    run(["zfs", "destroy", sn])


def main():
    load_env()
    cfg = tomllib.loads(CONF.read_text())
    a = sys.argv[1:] or ["status"]
    cmd, args = a[0], a[1:]
    try:
        if cmd == "tick":
            cmd_tick(cfg)
        elif cmd == "sync":
            cmd_sync(cfg)
        elif cmd == "status":
            cmd_status(cfg)
        elif cmd == "drift":
            cmd_drift(cfg)
        elif cmd == "prune":
            cmd_prune(cfg)
        elif cmd == "onboard":
            cmd_onboard(cfg, *args)
        elif cmd == "reconf":
            cmd_reconf(cfg, *args)
        elif cmd in ("failover", "failback", "pause", "resume"):
            cmd_manual(cfg, cmd, args[0])
        elif cmd == "setmode":
            if args[1] not in MODES:
                sys.exit(f"mode must be one of {MODES}")
            s = st_load(args[0])
            s.update(mode=args[1], fails=0, stable=0)
            st_save(args[0], s)
        elif cmd == "notify-test":
            notify(cfg, "ha-failover test", "PushOver is working.", 0)
        else:
            sys.exit(__doc__)
    except Skip as e:
        log(str(e))


if __name__ == "__main__":
    main()
