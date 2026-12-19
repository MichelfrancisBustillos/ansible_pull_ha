#!/usr/bin/env python3
"""Dry-run harness for files/ha-failover.py. Linux only (the controller uses fcntl/killpg).

No real Proxmox, ZFS, SSH or PushOver is touched. `ssh`, `pct`, `zfs`, `syncoid` and `rsync` are
stubs on PATH that read and write a small "world" directory; health endpoints are local HTTP servers.
Needs to bind 127.0.0.1:443 for the internet probe (run as root, or change PROBE_PORT in the controller).

Run:  python3 tests/test_dryrun.py -v
"""
import json
import os
import re
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import tomllib
import unittest
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "files" / "ha-failover.py"

STUB = r'''#!/usr/bin/env python3
import os, sys, re
W = os.environ["HA_WORLD"]
name = os.path.basename(sys.argv[0])
args = sys.argv[1:]
def f(n): return os.path.join(W, n)
def has(n): return os.path.exists(f(n))
def rd(n, d=""):
    try: return open(f(n)).read().strip()
    except FileNotFoundError: return d
def wr(n, v): open(f(n), "w").write(v)
def log(s): open(f("calls.log"), "a").write(s + "\n")

if name == "ssh":
    remote = args[-1]
    host = args[-2].split("@")[-1]
    log(f"ssh {host} {remote}")
    if has("home_down"): sys.exit(255)
    m = re.search(r"pct (status|start|shutdown|config) (\d+)", remote)
    if m:
        op, n = m.groups()
        if op == "status": print("status: " + rd(f"home_{n}", "stopped"))
        elif op == "start": wr(f"home_{n}", "running")
        elif op == "shutdown": wr(f"home_{n}", "stopped")
        elif op == "config": print(rd(f"homeconf_{n}"))
        sys.exit(0)
    if remote.startswith("mountpoint"): sys.exit(1 if has("nomount") else 0)
    if "zfs get" in remote: print("on"); sys.exit(0)
    sys.exit(0)
if name == "pct":
    op, n = args[0], args[1]
    log(f"pct {op} {n}")
    if op == "status": print("status: " + rd(f"off_{n}", "stopped"))
    elif op == "start": wr(f"off_{n}", "running")
    elif op == "shutdown": wr(f"off_{n}", "stopped")
    sys.exit(0)
if name == "zfs":
    log("zfs " + " ".join(args)); sys.exit(0)
if name == "syncoid":
    src, dst = args[-2], args[-1]
    log(f"syncoid {'pull' if ':' in src else 'push'} {src} {dst}")
    if has("sync_fail"):
        print("CRITICAL ERROR: simulated", file=sys.stderr); sys.exit(2)
    sys.exit(0)
if name == "rsync":
    log("rsync " + " ".join(a for a in args if not a.startswith("-")))
    if has("rsync_fail"): sys.exit(23)
    sys.exit(0)
'''

PROBE_PORT = 443


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Health(BaseHTTPRequestHandler):
    world = None

    def log_message(self, *a):
        pass

    def do_GET(self):
        W = Health.world
        kind, _, n = self.path.strip("/").partition("/")
        ok = False
        has = lambda x: (W / x).exists()
        rd = lambda x, d="": (W / x).read_text().strip() if (W / x).exists() else d
        if kind == "home":
            ok = rd(f"home_{n}") == "running" and not has("home_down") and not has("home_unhealthy")
        elif kind == "off":
            ok = rd(f"off_{n}") == "running" and not has("off_never_healthy")
        elif kind == "hb":
            ok = not has("hb_down")
        self.send_response(200 if ok else 503)
        self.end_headers()


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Health)
        cls.port = cls.srv.server_address[1]
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def setUp(self):
        self.t = Path(tempfile.mkdtemp(prefix="hafo-"))
        for d in ("world", "state", "run", "lxc", "bin", "prom"):
            (self.t / d).mkdir()
        self.W = self.t / "world"
        Health.world = self.W
        for n in ("ssh", "pct", "zfs", "syncoid", "rsync"):
            p = self.t / "bin" / n
            p.write_text(STUB)
            p.chmod(p.stat().st_mode | stat.S_IEXEC)
        for vmid in (112, 104):
            (self.W / f"home_{vmid}").write_text("running")
            (self.W / f"off_{vmid}").write_text("stopped")
            (self.t / "lxc" / f"{vmid}.conf").write_text(f"rootfs: Storage:subvol-{vmid}-disk-1,size=25G\nonboot: 0\n")
        self.probe = None
        self.internet(True)
        self.write_conf()
        self.notifs = []

    def tearDown(self):
        self.internet(False)
        shutil.rmtree(self.t, ignore_errors=True)

    # -- helpers
    def internet(self, up):
        if self.probe:
            try:
                self.probe.shutdown(socket.SHUT_RDWR)   # wakes the blocked accept() so the port is really freed
            except OSError:
                pass
            self.probe.close()
            self.probe = None
        if up:
            s = socket.socket()
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", PROBE_PORT))
            s.listen(128)
            self.probe = s

            def drain(sock=s):
                while True:
                    try:
                        sock.accept()[0].close()
                    except OSError:
                        return
            threading.Thread(target=drain, daemon=True).start()

    def write_conf(self, hb=""):
        u = f"http://127.0.0.1:{self.port}"
        (self.t / "services.toml").write_text(f'''
[global]
ssh_user="hafailover"
ssh_key="/nonexistent/key"
joplin_url="http://example.invalid/note"
internet_probes=["127.0.0.1"]
heartbeat_url="{hb}"
fail_threshold_min=5
failback_stable_min=15
start_timeout_s=3
dataset_sync_timeout_s=30
file_sync_min=15
file_sync_timeout_s=30
sync_stale_min=30
offsite_bridge="vmbr9"
offsite_vlan_tag=""
offsite_nameserver="10.9.0.1"
[group.bookorbit]
order=["authentik","booklore"]
edge_vmid=113
[group.bookorbit.ct.authentik]
vmid=112
home_node="computron"
home_health="{u}/home/112"
offsite_health="{u}/off/112"
ip4="10.9.0.12/24"
gw4="10.9.0.1"
mounts=[]
[group.bookorbit.ct.booklore]
vmid=104
home_node="blazewake"
home_health="{u}/home/104"
offsite_health="{u}/off/104"
ip4="10.9.0.4/24"
gw4="10.9.0.1"
mounts=["mp0: /Bulk/library,mp=/mnt/Ark/Library"]
[[group.bookorbit.files]]
host="blazewake"
src="/mnt/Ark/Library/"
dst="/Bulk/library/"
mount_check="/mnt/Ark"
''')

    def run_ctl(self, *args, timeout=120):
        env = {
            "PATH": f"{self.t / 'bin'}:/usr/bin:/bin",
            "HA_WORLD": str(self.W), "HA_CONF": str(self.t / "services.toml"),
            "HA_ENV": str(self.t / "none.env"), "HA_KUMA": str(self.t / "none.kuma"),
            "HA_STATE": str(self.t / "state"), "HA_RUN": str(self.t / "run"),
            "HA_PROM": str(self.t / "prom" / "ha.prom"), "HA_PVE_LXC": str(self.t / "lxc"),
        }
        r = subprocess.run([sys.executable, str(SCRIPT), *args], env=env, capture_output=True,
                           text=True, timeout=timeout)
        out = r.stdout + r.stderr
        self.last = out
        self.notifs += re.findall(r"NOTIFY\[(\d)\] (.*)", out)
        return r.returncode, out

    def ticks(self, n):
        for _ in range(n):
            self.run_ctl("tick")

    def state(self):
        return json.loads((self.t / "state" / "bookorbit.json").read_text())

    def mode(self):
        p = self.t / "state" / "bookorbit.json"
        return json.loads(p.read_text())["mode"] if p.exists() else "HOME_ACTIVE"

    def flag(self, n, on=True):
        p = self.W / n
        p.write_text("1") if on else p.unlink(missing_ok=True)

    def calls(self):
        p = self.W / "calls.log"
        return p.read_text().splitlines() if p.exists() else []

    def titles(self):
        return [t for _, t in self.notifs]

    def has_notif(self, text):
        return any(text in t for t in self.titles())

    def off(self, vmid):
        return (self.W / f"off_{vmid}").read_text()

    def home(self, vmid):
        return (self.W / f"home_{vmid}").read_text()

    def do_failover(self):
        self.flag("home_down")
        self.ticks(5)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")


class TestNormal(Base):
    def test_all_healthy_no_action(self):
        self.ticks(8)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual(self.state()["fails"], 0)
        self.assertEqual(self.notifs, [])
        self.assertEqual(self.off(104), "stopped")

    def test_below_threshold_no_failover_and_resets(self):
        self.flag("home_unhealthy")
        self.ticks(4)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual(self.state()["fails"], 4)
        self.flag("home_unhealthy", False)
        self.ticks(1)
        self.assertEqual(self.state()["fails"], 0)
        self.assertEqual(self.notifs, [])

    def test_stopped_home_ct_is_started_by_controller(self):
        (self.W / "home_104").write_text("stopped")   # onboot=0 at home: controller must start it
        self.ticks(1)
        self.assertEqual(self.home(104), "running")
        self.ticks(1)
        self.assertEqual(self.state()["fails"], 0)

    def test_metrics_file(self):
        self.ticks(1)
        m = (self.t / "prom" / "ha.prom").read_text()
        self.assertIn('ha_failover_mode{group="bookorbit"} 0', m)
        self.assertIn("ha_failover_last_tick_timestamp_seconds", m)


class TestFailover(Base):
    def test_failover_when_home_unreachable(self):
        self.flag("home_down")
        self.ticks(4)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.ticks(1)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertEqual((self.off(112), self.off(104)), ("running", "running"))
        starts = [c for c in self.calls() if c.startswith("pct start")]
        self.assertEqual(starts[:2], ["pct start 112", "pct start 104"], "authentik must start before booklore")
        self.assertIn("readonly=off", " ".join(self.calls()))
        self.assertTrue(self.has_notif("FAILOVER started"))
        self.assertTrue(self.has_notif("FAILOVER complete"))
        # unreachable home: no fencing/final sync possible, and none attempted via syncoid
        self.assertFalse([c for c in self.calls() if c.startswith("syncoid")])

    def test_failover_fences_reachable_but_hung_home(self):
        self.flag("home_unhealthy")
        self.ticks(5)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertEqual((self.home(112), self.home(104)), ("stopped", "stopped"), "home must be fenced")
        shut = [c for c in self.calls() if "pct shutdown" in c]
        self.assertTrue(shut[0].endswith("--forceStop 1") or "104" in shut[0], shut)
        self.assertIn("104", shut[0], "stop order is reversed: booklore first")
        self.assertTrue([c for c in self.calls() if c.startswith("syncoid pull")], "final delta pull expected")

    def test_failover_failure_goes_to_error_and_pages(self):
        self.flag("home_down")
        self.flag("off_never_healthy")
        self.ticks(5)
        self.assertEqual(self.mode(), "ERROR")
        self.assertIn(("2", [t for _, t in self.notifs if "FAILOVER FAILED" in t][0]), self.notifs)
        self.ticks(1)  # nag
        self.assertEqual(self.mode(), "ERROR")

    def test_blind_mode_no_internet(self):
        self.internet(False)
        self.flag("home_down")
        self.ticks(10)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual(self.state()["fails"], 0)
        self.assertIn("blind", self.last)

    def test_heartbeat_veto_then_failover(self):
        self.write_conf(hb=f"http://127.0.0.1:{self.port}/hb/x")
        self.flag("home_down")
        self.ticks(8)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual(sum("Failover vetoed" in t for t in self.titles()), 1, "veto notified once")
        self.flag("hb_down")
        self.ticks(1)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")

    def test_veto_does_not_apply_when_home_reachable_but_unhealthy(self):
        self.write_conf(hb=f"http://127.0.0.1:{self.port}/hb/x")
        self.flag("home_unhealthy")
        self.ticks(5)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")

    def test_paused_group_never_fails_over(self):
        self.run_ctl("pause", "bookorbit")
        self.flag("home_down")
        self.ticks(10)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.run_ctl("resume", "bookorbit")
        self.ticks(5)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")

    def test_resume_interrupted_failover(self):
        self.flag("home_down")
        self.run_ctl("setmode", "bookorbit", "FAILING_OVER")
        self.ticks(1)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertEqual(self.off(104), "running")

    def test_manual_failover_requires_home_active(self):
        self.run_ctl("setmode", "bookorbit", "OFFSITE_ACTIVE")
        rc, out = self.run_ctl("failover", "bookorbit")
        self.assertNotEqual(rc, 0)


class TestEdge(Base):
    def test_edge_starts_after_standbys_and_stops_before_cutover(self):
        self.do_failover()
        starts = [c for c in self.calls() if c.startswith("pct start")]
        self.assertEqual(starts, ["pct start 112", "pct start 104", "pct start 113"], "edge starts last")
        self.assertEqual(self.off(113), "running")
        (self.W / "home_down").unlink()
        (self.W / "home_112").write_text("stopped")
        (self.W / "home_104").write_text("stopped")
        self.ticks(15)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual(self.off(113), "stopped")
        shut = [c for c in self.calls() if c.startswith("pct shutdown")]
        self.assertEqual(shut[0], "pct shutdown 113", "edge stops first, before the standbys")


class TestFailback(Base):
    def recover_home(self):
        self.flag("home_down", False)
        (self.W / "home_112").write_text("stopped")   # host rebooted, onboot=0
        (self.W / "home_104").write_text("stopped")

    def test_failback_after_stable_window(self):
        self.do_failover()
        self.recover_home()
        self.ticks(14)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE", "must wait the full stability window")
        self.ticks(1)
        self.assertEqual(self.mode(), "HOME_ACTIVE")
        self.assertEqual((self.home(112), self.home(104)), ("running", "running"))
        self.assertEqual((self.off(112), self.off(104)), ("stopped", "stopped"))
        c = self.calls()
        self.assertTrue([x for x in c if x.startswith("syncoid push")])
        self.assertTrue([x for x in c if x.startswith("rsync")])
        self.assertTrue(self.has_notif("FAILBACK started") and self.has_notif("FAILBACK complete"))
        # off-site standby becomes read-only again
        self.assertIn("zfs set readonly=on", "\n".join(c))

    def test_home_flapping_resets_stability(self):
        self.do_failover()
        self.recover_home()
        self.ticks(10)
        self.flag("home_down")
        self.ticks(1)
        self.assertEqual(self.state()["stable"], 0)
        self.flag("home_down", False)
        self.ticks(14)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")

    def test_home_serving_while_offsite_active_is_fenced(self):
        self.do_failover()
        self.flag("home_down", False)          # home came back and *auto-started* its CTs
        (self.W / "home_104").write_text("running")
        self.ticks(1)
        self.assertEqual(self.home(104), "stopped", "split-brain guard: home CT must be stopped")

    def test_failback_rolls_back_when_resync_fails(self):
        self.do_failover()
        self.recover_home()
        self.flag("rsync_fail")
        self.ticks(15)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertEqual(self.off(104), "running")
        self.assertEqual(self.home(104), "stopped")
        self.assertTrue(self.has_notif("FAILBACK aborted"))
        self.assertGreater(self.state()["failback_after"], 0)
        self.flag("rsync_fail", False)
        self.ticks(20)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE", "1h backoff must hold")

    def test_failback_rolls_back_when_dataset_push_fails(self):
        self.do_failover()
        self.recover_home()
        self.flag("sync_fail")
        self.ticks(15)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertTrue(self.has_notif("FAILBACK aborted"))

    def test_failback_rolls_back_when_home_never_healthy(self):
        self.do_failover()
        self.recover_home()
        self.flag("home_unhealthy")
        self.ticks(1)        # unhealthy flag only affects health, not reachability
        self.ticks(14)
        self.assertEqual(self.mode(), "OFFSITE_ACTIVE")
        self.assertEqual(self.off(104), "running")
        self.assertTrue(self.has_notif("FAILBACK aborted"))

    def test_resume_interrupted_failback(self):
        self.do_failover()
        self.recover_home()
        self.run_ctl("setmode", "bookorbit", "FAILING_BACK")
        self.ticks(1)
        self.assertEqual(self.mode(), "HOME_ACTIVE")


class TestSync(Base):
    def test_sync_ok_records_time_and_runs_both_kinds(self):
        self.run_ctl("sync")
        self.assertTrue((self.t / "state" / "bookorbit.sync").exists())
        c = self.calls()
        self.assertEqual(len([x for x in c if x.startswith("syncoid pull")]), 2)
        self.assertEqual(len([x for x in c if x.startswith("rsync")]), 1)
        self.assertEqual(self.notifs, [])

    def test_dataset_sync_failure_notifies_on_second_then_recovers(self):
        self.flag("sync_fail")
        self.run_ctl("sync")
        self.assertEqual(self.notifs, [], "one failure is not worth a page")
        self.run_ctl("sync")
        self.assertEqual(sum("REPLICATION FAILING" in t for t in self.titles()), 1)
        self.run_ctl("sync")
        self.assertEqual(sum("REPLICATION FAILING" in t for t in self.titles()), 1, "no repeat spam")
        self.flag("sync_fail", False)
        self.run_ctl("sync")
        self.assertTrue(self.has_notif("Replication recovered"))

    def test_file_sync_failure_notifies_separately(self):
        self.flag("rsync_fail")
        self.run_ctl("sync")
        self.run_ctl("sync")
        t = [x for x in self.titles() if "REPLICATION FAILING" in x]
        self.assertEqual(len(t), 1)
        self.assertIn("files", t[0])

    def test_file_sync_refused_when_source_not_mounted(self):
        self.flag("nomount")
        self.run_ctl("sync")
        self.run_ctl("sync")
        self.assertFalse([c for c in self.calls() if c.startswith("rsync")], "must never rsync from an unmounted share")
        self.assertTrue(self.has_notif("REPLICATION FAILING"))

    def test_sync_skipped_when_home_unhealthy_or_not_home_active(self):
        self.flag("home_unhealthy")
        self.run_ctl("sync")
        self.assertFalse([c for c in self.calls() if c.startswith("syncoid")])
        self.flag("home_unhealthy", False)
        self.run_ctl("setmode", "bookorbit", "OFFSITE_ACTIVE")
        self.run_ctl("sync")
        self.assertFalse([c for c in self.calls() if c.startswith("syncoid")], "never pull over a live off-site copy")

    def test_stale_replication_alert(self):
        self.run_ctl("sync")
        (self.t / "state" / "bookorbit.sync").write_text("1")     # 1970
        self.ticks(1)
        self.assertTrue(self.has_notif("REPLICATION STALE"))
        self.ticks(1)
        self.assertEqual(sum("REPLICATION STALE" in t for t in self.titles()), 1)

    def test_sync_skips_group_until_standby_onboarded(self):
        (self.t / "lxc" / "104.conf").unlink()
        for _ in range(3):
            rc, out = self.run_ctl("sync")
            self.assertEqual(rc, 0, out)
        self.assertNotIn("Traceback", out)
        self.assertIn("not onboarded", out)
        self.assertEqual(self.notifs, [], "setup in progress is not a replication failure")
        self.assertFalse([c for c in self.calls() if c.startswith(("syncoid", "rsync"))])

    def test_busy_lock_skips_run(self):
        f = open(self.t / "run" / "ha-failover-bookorbit.lock", "w")
        fcntl.flock(f, fcntl.LOCK_EX)
        self.run_ctl("sync")
        f.close()
        self.assertIn("busy", self.last)
        self.assertFalse([c for c in self.calls() if c.startswith("syncoid")])


HOME_CONF = """arch: amd64
cores: 2
features: nesting=1,keyctl=1
hostname: booklore
memory: 4096
mp0: /mnt/Ark,mp=/mnt/Ark
mp1: /mnt/dropbox-110,mp=/mnt/dropbox
nameserver: 192.0.2.53
net0: name=eth0,bridge=vmbr0,hwaddr=BC:24:11:AA:BB:CC,ip=dhcp,tag=97,type=veth
onboot: 1
ostype: debian
rootfs: Storage:subvol-104-disk-1,size=25G
startup: order=3
digest: abcdef

[pre-upgrade]
cores: 1
snaptime: 123
"""


class TestOnboard(Base):
    def setUp(self):
        super().setUp()
        (self.t / "lxc" / "104.conf").unlink()
        (self.W / "homeconf_104").write_text(HOME_CONF)

    def test_onboard_builds_standby_config(self):
        rc, out = self.run_ctl("onboard", "bookorbit", "booklore")
        self.assertEqual(rc, 0, out)
        conf = (self.t / "lxc" / "104.conf").read_text()
        self.assertIn("onboot: 0", conf)
        self.assertNotIn("onboot: 1", conf)
        self.assertNotIn("digest", conf)
        self.assertNotIn("[pre-upgrade]", conf)
        self.assertNotIn("/mnt/dropbox-110", conf)
        self.assertNotIn("mp0: /mnt/Ark,mp=/mnt/Ark\n", conf)
        self.assertIn("mp0: /Bulk/library,mp=/mnt/Ark/Library", conf)
        self.assertIn("bridge=vmbr9", conf)
        self.assertNotIn("tag=97", conf)
        self.assertIn("ip=10.9.0.4/24,gw=10.9.0.1", conf)
        self.assertIn("nameserver: 10.9.0.1", conf)
        mac = re.search(r"hwaddr=([0-9A-F:]+)", conf)[1]
        self.assertTrue(mac.startswith("BC:24:11:") and mac != "BC:24:11:AA:BB:CC")
        calls = "\n".join(self.calls())
        self.assertIn("syncoid pull hafailover@blazewake:Storage/subvol-104-disk-1 Storage/subvol-104-disk-1", calls)
        self.assertIn("zfs set readonly=on Storage/subvol-104-disk-1", calls)

    def test_mac_is_stable_across_runs(self):
        self.run_ctl("onboard", "bookorbit", "booklore")
        a = re.search(r"hwaddr=([0-9A-F:]+)", (self.t / "lxc" / "104.conf").read_text())[1]
        (self.t / "lxc" / "104.conf").unlink()
        self.run_ctl("onboard", "bookorbit", "booklore")
        b = re.search(r"hwaddr=([0-9A-F:]+)", (self.t / "lxc" / "104.conf").read_text())[1]
        self.assertEqual(a, b)

    def test_reconf_rewrites_standby_and_refuses_when_not_home_active(self):
        self.run_ctl("onboard", "bookorbit", "booklore")
        good = (self.t / "lxc" / "104.conf").read_text()
        (self.t / "lxc" / "104.conf").write_text(good.replace("memory: 4096", "memory: 1"))
        rc, out = self.run_ctl("reconf", "bookorbit", "booklore")
        self.assertEqual(rc, 0, out)
        self.assertEqual((self.t / "lxc" / "104.conf").read_text(), good)
        self.run_ctl("setmode", "bookorbit", "OFFSITE_ACTIVE")
        rc, out = self.run_ctl("reconf", "bookorbit", "booklore")
        self.assertNotEqual(rc, 0)
        self.assertIn("not HOME_ACTIVE", out)

    def test_onboard_refuses_existing_ct(self):
        self.run_ctl("onboard", "bookorbit", "booklore")
        rc, out = self.run_ctl("onboard", "bookorbit", "booklore")
        self.assertNotEqual(rc, 0)
        self.assertIn("already exists", out)

    def test_onboard_aborts_on_seed_failure(self):
        self.flag("sync_fail")
        rc, out = self.run_ctl("onboard", "bookorbit", "booklore")
        self.assertNotEqual(rc, 0)
        self.assertFalse((self.t / "lxc" / "104.conf").exists(), "no half-made standby CT")

    def test_drift_detection(self):
        self.run_ctl("onboard", "bookorbit", "booklore")
        self.run_ctl("drift")
        self.assertFalse(self.has_notif("CT 104"), "fresh standby must not report drift")
        (self.W / "homeconf_104").write_text(HOME_CONF.replace("memory: 4096", "memory: 8192"))
        self.run_ctl("drift")
        self.assertTrue(self.has_notif("Standby config drift: CT 104"))


class TestShippedConfig(unittest.TestCase):
    def test_services_toml_parses_and_is_consistent(self):
        cfg = tomllib.loads((REPO / "files" / "services.toml").read_text())
        g = cfg["global"]
        for k in ("ssh_user", "ssh_key", "joplin_url", "internet_probes", "fail_threshold_min",
                  "failback_stable_min", "start_timeout_s", "dataset_sync_timeout_s", "file_sync_min", "file_sync_timeout_s",
                  "sync_stale_min", "offsite_bridge"):
            self.assertIn(k, g)
        for name, grp in cfg["group"].items():
            self.assertEqual(sorted(grp["order"]), sorted(grp["ct"]), f"{name}: order must list every CT")
            for ct in grp["ct"].values():
                for k in ("vmid", "home_node", "home_health", "offsite_health", "ip4", "gw4", "mounts"):
                    self.assertIn(k, ct)
            for f in grp.get("files", []):
                for k in ("host", "src", "dst", "mount_check"):
                    self.assertIn(k, f)

    def test_vault_file_is_encrypted_if_present(self):
        v = REPO / "vars" / "vault.yml"
        if v.exists():
            self.assertTrue(v.read_text().startswith("$ANSIBLE_VAULT;"), "vars/vault.yml must be ansible-vault encrypted")

    def test_no_secrets_in_repo(self):
        pat = re.compile(r"(PUSHOVER_TOKEN|api[_-]?key|password)\s*[=:]\s*['\"]?[A-Za-z0-9]{20,}", re.I)
        for p in REPO.rglob("*"):
            if p.is_file() and ".git" not in p.parts and p.suffix not in (".pyc",):
                self.assertIsNone(pat.search(p.read_text(errors="ignore")), f"possible secret in {p}")


if __name__ == "__main__":
    unittest.main()
