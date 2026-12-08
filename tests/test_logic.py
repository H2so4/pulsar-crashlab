"""Pure logic tests: no network, no pulsar-client needed.

    python -m unittest discover -v
"""

import json
import re
import shutil
import struct
import subprocess
import unittest
from pathlib import Path

from pulsarlab import logic

from pulsarlab.logic import (post_allowed, bookie_facts, freshness, OWNED, SILENT, UNKNOWN, UNOWNED, Incarnations, Names, bundle_states, ensemble_for_entry,
                             key_hash, lite, murmur3_32, owner_events, partition_state, per_second, short_name)

LAB_HTML = Path(__file__).resolve().parent.parent / "pulsarlab" / "static" / "lab.html"


def no_dns(_):
    raise AssertionError("DNS must not be used here")


class NamesTest(unittest.TestCase):
    def test_compose_names_by_reverse_dns(self):
        rdns = {"172.19.0.7": "pulsar-crashlab-broker-2.pulsar-crashlab_default",
                "172.19.0.3": "pulsar-crashlab-bookie-1.pulsar-crashlab_default",
                "172.19.0.9": "pulsar-crashlab-proxy-1.pulsar-crashlab_default",
                "172.19.0.2": "pulsar-crashlab-zookeeper-1.pulsar-crashlab_default"}
        names = Names(forward=no_dns, reverse=lambda ip: rdns[ip])
        self.assertEqual(names("172.19.0.7:8080"), "broker-2")
        self.assertEqual(names("172.19.0.3:3181"), "bookie-1")
        self.assertEqual(names("pulsar://172.19.0.9:6650"), "proxy")
        self.assertEqual(names("172.19.0.2"), "zookeeper")

    def test_k8s_fqdns_need_no_dns(self):
        names = Names(forward=no_dns, reverse=no_dns)
        self.assertEqual(names("pulsar-broker-0.pulsar-broker.pulsar.svc.cluster.local:8080"), "broker-0")
        self.assertEqual(names("pulsar-bookie-1.pulsar-bookie.pulsar.svc.cluster.local:3181"), "bookie-1")
        self.assertEqual(names("pulsar://pulsar-proxy:6650"), "proxy")
        self.assertEqual(names("http://pulsar-broker-3.pulsar-broker.pulsar.svc.cluster.local:8080/admin"), "broker-3")
        self.assertEqual(short_name("bookie"), "bookie")

    def test_ip_via_forward_map(self):
        fwd = {"pulsar-broker-1.pulsar-broker.pulsar.svc.cluster.local": "10.42.0.15",
               "pulsar-bookie-0.pulsar-bookie.pulsar.svc.cluster.local": "10.42.0.20"}
        def rev(ip):
            raise OSError("no PTR")
        names = Names(forward=lambda h: fwd[h], reverse=rev)
        names.refresh(["pulsar-broker-1.pulsar-broker.pulsar.svc.cluster.local:8080",
                       "pulsar-bookie-0.pulsar-bookie.pulsar.svc.cluster.local:3181",
                       "192.0.2.7:8080"])  # an IP id with no record stays its address
        self.assertEqual(names("10.42.0.15"), "broker-1")
        self.assertEqual(names("10.42.0.20:3181"), "bookie-0")
        self.assertEqual(names("192.0.2.7:8080"), "192.0.2.7")

    def test_ip_fallbacks(self):
        clock = [0.0]
        answers = {"10.0.0.9": "pulsar-crashlab-broker-1.pulsar-crashlab_default"}

        def rev(ip):
            if ip not in answers:
                raise OSError("no PTR")
            return answers[ip]
        names = Names(forward=no_dns, reverse=rev, clock=lambda: clock[0], ttl=15)
        self.assertEqual(names("10.0.0.9:8080"), "broker-1")
        del answers["10.0.0.9"]  # container killed: its DNS record is gone
        clock[0] = 100
        # keeps the last good name, for a while, labelled as only last known (audit 4 #11)
        self.assertEqual(names("10.0.0.9:8080"), "broker-1 (last known)")
        self.assertEqual(names.lookup("10.0.0.9:8080")["via"], "last known")
        self.assertEqual(names.label_all(["10.0.0.9:8080"]), {"10.0.0.9:8080": "broker-1 (last known)"})
        clock[0] = 300
        self.assertEqual(names("10.0.0.9:8080"), "10.0.0.9")  # too old to name it: the address
        self.assertEqual(names("10.0.0.99"), "10.0.0.99")  # never known: the IP


def murmur3_reference(data: bytes, seed=0) -> int:
    """Independent MurmurHash3 x86_32 (struct based), for cross-checking logic.murmur3_32."""
    m = 0xFFFFFFFF
    h = seed & m
    nblocks = len(data) // 4
    for (k,) in struct.iter_unpack("<I", data[:nblocks * 4]):
        k = (k * 0xCC9E2D51) & m
        k = ((k << 15) | (k >> 17)) & m
        k = (k * 0x1B873593) & m
        h ^= k
        h = ((h << 13) | (h >> 19)) & m
        h = (h * 5 + 0xE6546B64) & m
    tail = data[nblocks * 4:]
    k = 0
    if len(tail) >= 3:
        k ^= tail[2] << 16
    if len(tail) >= 2:
        k ^= tail[1] << 8
    if len(tail) >= 1:
        k ^= tail[0]
        k = (k * 0xCC9E2D51) & m
        k = ((k << 15) | (k >> 17)) & m
        k = (k * 0x1B873593) & m
        h ^= k
    h ^= len(data)
    for shift, mul in ((16, 0x85EBCA6B), (13, 0xC2B2AE35)):
        h ^= h >> shift
        h = (h * mul) & m
    return h ^ (h >> 16)


KEYS = [f"k{i}" for i in range(64)] + ["", "a", "ab", "abc", "abcd", "order-123456", "ключ", "日本語キー"]


class KeyHashTest(unittest.TestCase):
    def test_known_vectors(self):
        self.assertEqual(murmur3_32(b""), 0)
        self.assertEqual(murmur3_32(b"hello"), 0x248BFA47)
        self.assertEqual(murmur3_32(b"The quick brown fox jumps over the lazy dog"), 0x2E4FF723)

    def test_matches_reference_and_range(self):
        for k in KEYS:
            ref = murmur3_reference(k.encode())
            self.assertEqual(murmur3_32(k.encode()), ref, k)
            h = key_hash(k)
            self.assertEqual(h, (ref & 0x7FFFFFFF) % 65535 + 1, k)
            self.assertTrue(1 <= h <= 65535, k)

    @unittest.skipUnless(shutil.which("node"), "node not installed")
    def test_page_keyhash_matches(self):
        """The page's keyHash() (run by node) gives the same slots as the Python port."""
        html = LAB_HTML.read_text()
        src = re.search(r"function murmur3\(str\) \{.*?\n\}\nconst keyHash = [^\n]*\n", html, re.S)
        self.assertIsNotNone(src, "murmur3/keyHash not found in lab.html")
        script = src.group(0) + f"console.log(JSON.stringify({json.dumps(KEYS)}.map(keyHash)));"
        out = subprocess.run(["node", "-"], input=script, capture_output=True, text=True, timeout=30, check=True).stdout
        self.assertEqual(json.loads(out), [key_hash(k) for k in KEYS])


class PageScriptTest(unittest.TestCase):
    @unittest.skipUnless(shutil.which("node"), "node not installed")
    def test_page_script_parses(self):
        """A syntax error in the page's one script blanks the whole UI; catch it here."""
        html = LAB_HTML.read_text()
        js = html[html.index("<script>") + len("<script>"):html.rindex("</script>")]
        # new Function parses without running: the page's DOM calls never execute.
        out = subprocess.run(["node", "-e", "new Function(require('fs').readFileSync(0, 'utf8'))"], input=js,
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr[-600:])

class IncarnationTest(unittest.TestCase):
    def test_unique_per_start_and_per_boot(self):
        inc = Incarnations(boot=1000)
        ids = [inc.new("producer-1"), inc.new("producer-2"), inc.new("producer-1"), inc.new("producer-1")]
        self.assertEqual(len(set(ids)), len(ids))
        self.assertTrue(all("producer-" in i for i in ids))
        self.assertNotIn(Incarnations(boot=1001).new("producer-1"), ids)  # a lab restart never repeats an id


R1, R2, R3 = "0x00000000_0x40000000", "0x40000000_0x80000000", "0x80000000_0xffffffff"


class OwnershipTest(unittest.TestCase):
    def test_owned_unowned(self):
        st = bundle_states([R1, R2, R3], ["broker-1", "broker-2"], {"broker-1": {R1}, "broker-2": {R2}})
        self.assertEqual((st[R1]["state"], st[R1]["owner"]), (OWNED, "broker-1"))
        self.assertEqual((st[R2]["state"], st[R2]["owner"]), (OWNED, "broker-2"))
        self.assertEqual((st[R3]["state"], st[R3]["owner"]), (UNOWNED, None))

    def test_silent_broker_keeps_what_it_held(self):
        prev = bundle_states([R1, R2, R3], ["broker-1", "broker-2"], {"broker-1": {R1, R3}, "broker-2": {R2}})
        st = bundle_states([R1, R2, R3], ["broker-1", "broker-2"], {"broker-1": None, "broker-2": {R2}}, prev)
        self.assertEqual((st[R1]["state"], st[R1]["owner"]), (SILENT, "broker-1"))
        self.assertEqual((st[R3]["state"], st[R3]["owner"]), (SILENT, "broker-1"))
        self.assertEqual(st[R2]["state"], OWNED)

    def test_unknown_when_a_silent_broker_might_hold_it(self):
        # never saw R3's owner, and broker-1 does not answer: it could be holding it
        st = bundle_states([R3], ["broker-1", "broker-2"], {"broker-1": None, "broker-2": set()})
        self.assertEqual(st[R3]["state"], UNKNOWN)

    def test_unknown_when_broker_list_unreadable(self):
        prev = bundle_states([R1], ["broker-1"], {"broker-1": {R1}})
        st = bundle_states([R1], None, {}, prev)
        self.assertEqual((st[R1]["state"], st[R1]["owner"], st[R1]["last_owner"]), (UNKNOWN, None, "broker-1"))

    def test_session_expired_then_reassigned(self):
        s0 = bundle_states([R1], ["broker-1", "broker-2"], {"broker-1": {R1}, "broker-2": set()})
        s1 = bundle_states([R1], ["broker-1", "broker-2"], {"broker-1": None, "broker-2": set()}, s0)
        s2 = bundle_states([R1], ["broker-2"], {"broker-2": set()}, s1)  # broker-1 deregistered
        s3 = bundle_states([R1], ["broker-2"], {"broker-2": {R1}}, s2)
        self.assertEqual([s[R1]["state"] for s in (s0, s1, s2, s3)], [OWNED, SILENT, UNOWNED, OWNED])
        self.assertEqual(s2[R1]["last_owner"], "broker-1")

    def test_partition_state(self):
        st = bundle_states([R1], ["broker-1"], {"broker-1": {R1}})
        self.assertEqual(partition_state(R1, st)["owner"], "broker-1")
        self.assertEqual(partition_state(None, st, "broker-9")["state"], UNKNOWN)
        self.assertEqual(partition_state(None, st, "broker-9")["last_owner"], "broker-9")
        self.assertEqual(partition_state(R2, st)["state"], UNKNOWN)  # bundle we have no state for


def part(n, state, owner, last=None):
    return {"n": n, "state": state, "owner": owner, "last_owner": last if last is not None else owner}


class OwnerEventsTest(unittest.TestCase):
    def test_no_event_without_change(self):
        self.assertEqual(owner_events([part(0, OWNED, "broker-1")], [part(0, OWNED, "broker-1")]), [])

    def test_failed_request_is_not_a_move(self):
        a = [part(0, OWNED, "broker-1")]
        gap = [part(0, UNKNOWN, None, "broker-1")]
        self.assertEqual(owner_events(a, gap), [])
        self.assertEqual(owner_events(gap, a), [])  # same owner after the gap: nothing happened

    def test_change_after_gap_says_so(self):
        msgs = owner_events([part(0, UNKNOWN, None, "broker-1")], [part(0, OWNED, "broker-2")])
        self.assertEqual(len(msgs), 1)
        self.assertIn("observed owner change broker-1 -> broker-2", msgs[0])
        self.assertIn("gap", msgs[0])

    def test_silent_then_elsewhere(self):
        msgs = owner_events([part(0, SILENT, "broker-1")], [part(0, OWNED, "broker-2")])
        self.assertEqual(msgs, ["partition 0: observed owner change broker-1 -> broker-2"])

    def test_unowned(self):
        msgs = owner_events([part(0, OWNED, "broker-1")], [part(0, UNOWNED, None, "broker-1")])
        self.assertEqual(len(msgs), 1)
        self.assertIn("observed unowned", msgs[0])
        msgs = owner_events([part(0, UNOWNED, None, "broker-1")], [part(0, OWNED, "broker-1")])
        self.assertEqual(msgs, [])  # reloaded on the same broker: not a move
        msgs = owner_events([part(0, UNOWNED, None, None)], [part(0, OWNED, "broker-2")])
        self.assertEqual(msgs, ["partition 0: observed owned by broker-2"])

    def test_never_says_moved(self):
        msgs = owner_events([part(0, OWNED, "a"), part(1, OWNED, "a")], [part(0, OWNED, "b"), part(1, UNOWNED, None, "a")])
        self.assertTrue(all("moved" not in m for m in msgs))


class EnsembleTest(unittest.TestCase):
    ENS = {"0": [{"id": "b1:3181"}, {"id": "b2:3181"}],
           "120": [{"id": "b1:3181"}, {"id": "b3:3181"}],
           "4000": [{"id": "b3:3181"}, {"id": "b4:3181"}]}

    def test_picks_ensemble_covering_entry(self):
        self.assertEqual(ensemble_for_entry(self.ENS, 0), ["b1:3181", "b2:3181"])
        self.assertEqual(ensemble_for_entry(self.ENS, 119), ["b1:3181", "b2:3181"])
        self.assertEqual(ensemble_for_entry(self.ENS, 120), ["b1:3181", "b3:3181"])
        self.assertEqual(ensemble_for_entry(self.ENS, 3999), ["b1:3181", "b3:3181"])
        self.assertEqual(ensemble_for_entry(self.ENS, 10**6), ["b3:3181", "b4:3181"])

    def test_numeric_order_not_string_order(self):
        ens = {"9": ["x"], "10": ["y"]}  # "10" < "9" as strings
        self.assertEqual(ensemble_for_entry(ens, 12), ["y"])

    def test_before_first(self):
        self.assertIsNone(ensemble_for_entry({"5": ["x"]}, 2))


class MiscTest(unittest.TestCase):
    def test_per_second_uses_elapsed(self):
        self.assertEqual(per_second({"acked": 150}, 1.5), {"acked": 100.0})
        self.assertEqual(per_second({"acked": 0}, 0), {"acked": 0.0})

    def test_lite_marks_frames(self):
        f = {"t": 1, "cluster": {"partitions": [{"n": 0, "subs": [{"name": "c", "ranges": [[1, 5]]}]}]}}
        out = lite(f)
        self.assertTrue(out["ranges_dropped"])
        self.assertEqual(out["cluster"]["partitions"][0]["subs"][0]["ranges"], [])
        self.assertEqual(f["cluster"]["partitions"][0]["subs"][0]["ranges"], [[1, 5]])  # original untouched



class FreshnessTest(unittest.TestCase):
    def test_never_read_is_stale(self):
        self.assertEqual(freshness(0, 100, 3), {"age": None, "stale": True})

    def test_age_and_threshold(self):
        self.assertEqual(freshness(97, 100, 3), {"age": 3.0, "stale": False})
        self.assertEqual(freshness(96.5, 100, 3), {"age": 3.5, "stale": True})

    def test_clock_step_back_is_not_negative(self):
        self.assertEqual(freshness(101, 100, 3)["age"], 0.0)


class BookieFactsTest(unittest.TestCase):
    def test_registry_unreadable_is_unknown_not_false(self):
        f = bookie_facts(["b1:3181"], None, {"b1:3181": {"open": True, "err": None, "read_at": 5.0, "mono": 9.0}}, 10.0, 3)
        self.assertEqual(f, {"b1:3181": {"registered": None, "reachable": True, "reachable_err": None,
                                         "port_read_at": 5.0, "port_age_s": 1.0}})

    def test_running_but_not_registered(self):
        up = {"open": True, "err": None, "read_at": 5.0, "mono": 9.0}
        f = bookie_facts(["b1:3181", "b2:3181"], ["b1:3181"], {"b1:3181": up, "b2:3181": up}, 10.0, 3)
        self.assertEqual((f["b2:3181"]["registered"], f["b2:3181"]["reachable"]), (False, True))

    def test_not_checked_yet(self):
        self.assertIsNone(bookie_facts(["b1:3181"], [], {})["b1:3181"]["reachable"])


class PostAllowedTest(unittest.TestCase):
    def test_hosts(self):
        self.assertEqual(post_allowed(None, "192.0.2.10:8091"), "")
        self.assertEqual(post_allowed(None, "[::1]:8091"), "")
        self.assertEqual(post_allowed(None, "localhost:8091"), "")
        self.assertIn("not allowed", post_allowed(None, "evil.example:8091"))
        self.assertEqual(post_allowed(None, "box.mesh.lan:8091", (".mesh.lan",)), "")
        self.assertEqual(post_allowed(None, "lab.home", ("lab.home",)), "")
        self.assertIn("not allowed", post_allowed(None, "notmesh.lan", (".mesh.lan",)))
        self.assertIn("no Host", post_allowed(None, ""))

    def test_origin_must_be_this_host(self):
        self.assertEqual(post_allowed("http://10.0.0.5:8091", "10.0.0.5:8091"), "")
        self.assertIn("origin", post_allowed("http://evil.example", "10.0.0.5:8091"))
        self.assertIn("origin", post_allowed("http://10.0.0.5:9999", "10.0.0.5:8091"))

if __name__ == "__main__":
    unittest.main()


class ZooKeeperWordsTest(unittest.TestCase):
    DUMP = """SessionTracker dump:
Session Sets (3)/(3):
1 expire at Sun Dec 06 06:04:08 GMT 2026:
	0x10a
2 expire at Sun Dec 06 06:04:36 GMT 2026:
	0x10b
	0x10c
ephemeral nodes dump:
Sessions with Ephemerals (3):
0x10a:
	/loadbalance/brokers/172.19.0.7:8080
	/namespace/lab/demo/0xe0000000_0xf0000000
0x10b:
	/ledgers/available/172.19.0.3:3181
0x10c:
	/ledgers/underreplication/locks/urL1
Connections dump:
Connections Sets (1)/(2):
2 expire at Sun Dec 06 06:04:40 GMT 2026:
	ip: /172.19.0.3:42758 sessionId: 0x10b
	ip: /172.19.0.8:42758 sessionId: 0x0
"""

    def test_dump_gives_expiry_paths_and_connection(self):
        from pulsarlab.logic import parse_zk_dump
        s = parse_zk_dump(self.DUMP)
        self.assertEqual(s["0x10a"]["expire"], 1796537048)  # 2026-12-06T06:04:08Z
        self.assertFalse(s["0x10a"]["connected"])
        self.assertTrue(s["0x10b"]["connected"])
        self.assertIn("/namespace/lab/demo/0xe0000000_0xf0000000", s["0x10a"]["paths"])

    def test_registrations_name_brokers_and_bookies_only(self):
        from pulsarlab.logic import parse_zk_dump, zk_registrations
        r = zk_registrations(parse_zk_dump(self.DUMP))
        self.assertEqual(set(r), {"172.19.0.7:8080", "172.19.0.3:3181"})
        self.assertEqual(r["172.19.0.7:8080"]["sid"], "0x10a")

    def test_held_bundles_are_this_namespaces_ownership_znodes(self):
        from pulsarlab.logic import held_bundles
        paths = ["/namespace/lab/demo/0xe0000000_0xf0000000", "/namespace/pulsar/lab/192.0.2.7:8080/0x0_0x1",
                 "/loadbalance/brokers/192.0.2.7:8080", "/namespace/lab/demo/0x20000000_0x30000000"]
        self.assertEqual(held_bundles(paths, "lab/demo"), ["0x20000000_0x30000000", "0xe0000000_0xf0000000"])

    def test_mntr(self):
        from pulsarlab.logic import parse_mntr
        m = parse_mntr('zk_version\t3.9.6\nzk_server_state\tleader\nzk_znode_count\t171.0\n'
                       'zk_jvm_pause_time_ms{quantile="0.5"}\tNaN\n')
        self.assertEqual(m, {"version": "3.9.6", "server_state": "leader", "znode_count": 171.0})


class ConsTest(unittest.TestCase):
    def test_cons_lists_connected_sessions(self):
        from pulsarlab.logic import cons_sessions
        t = " /172.19.0.3:36964[1](queued=0,sid=0x10000045488000b,lop=PING)\n /1.2.3.4:5[0](queued=0)\n"
        self.assertEqual(cons_sessions(t), {"0x10000045488000b"})


class VersionParseTest(unittest.TestCase):
    def test_metrics(self):
        from pulsarlab.logic import parse_version_metrics
        text = ('# HELP x\njvm_info{cluster="lab",runtime="OpenJDK",vendor="Amazon.com Inc.",version="21.0.12.1+12-LTS"} 1.0\n'
                'pulsar_version_info{cluster="lab",version="4.0.14",commit="652a5f0"} 1.0\n')
        self.assertEqual(parse_version_metrics(text), {"pulsar": "4.0.14", "commit": "652a5f0", "jvm": "21.0.12.1+12-LTS"})
        self.assertEqual(parse_version_metrics("nothing"), {})

    def test_srvr(self):
        from pulsarlab.logic import parse_srvr
        got = parse_srvr("Zookeeper version: 3.9.6-a355171b, built on 2026-09-03 19:29 UTC\nLatency min/avg/max: 0/0/0\n")
        self.assertEqual(got, {"version": "3.9.6", "commit": "a355171b", "built": "2026-09-03 19:29 UTC"})
        self.assertEqual(parse_srvr(""), {})

    def test_jars(self):
        from pulsarlab.logic import parse_jars
        ls = ("org.apache.bookkeeper-bookkeeper-server-4.17.4.jar org.apache.pulsar-pulsar-broker-4.0.14.jar "
              "org.apache.pulsar-pulsar-proxy-4.0.14.jar org.apache.pulsar-zookeeper-with-patched-admin-4.0.14.jar "
              "org.apache.zookeeper-zookeeper-jute-3.9.6.jar io.netty-netty-common-4.1.130.Final.jar")
        self.assertEqual(parse_jars(ls), {"bookkeeper": "4.17.4", "pulsar": "4.0.14", "pulsar proxy": "4.0.14",
                                          "zookeeper": "3.9.6"})


FIXTURES = Path(__file__).resolve().parent / "fixtures"  # responses captured from the compose cluster


def fixture(name):
    text = (FIXTURES / name).read_text()
    return json.loads(text) if name.endswith(".json") else text


class SegmentsTest(unittest.TestCase):
    def test_live_metadata(self):
        from pulsarlab.logic import ledger_summary, segments
        md = fixture("ledger_metadata.json")["15610"]
        seg = segments(md["allEnsembles"], lambda x: x.split(":")[0])
        self.assertEqual(seg, [{"first_entry": 0, "bookies": ["bookie-3", "bookie-2"],
                                "bookie_ids": ["bookie-3:3181", "bookie-2:3181"]}])
        chain = {"ledgers": [{"id": 15610, "state": "OPEN", "segments": seg}]}
        # ensemble order kept (finding 28): it decides which members an entry is placed on
        self.assertEqual(ledger_summary(chain), {"ledger": 15610, "ledger_state": "OPEN",
                                                 "ensemble": ["bookie-3", "bookie-2"], "ensemble_changes": 0})

    def test_numeric_order_and_unknown(self):
        from pulsarlab.logic import ledger_summary, segments
        seg = segments({"1200": ["b3:3181"], "0": ["b1:3181"], "300": ["b2:3181"]})
        self.assertEqual([s["first_entry"] for s in seg], [0, 300, 1200])
        self.assertEqual(ledger_summary({"ledgers": [{"id": 9, "segments": seg}]})["ensemble_changes"], 2)
        self.assertIsNone(ledger_summary({"ledgers": [{"id": 9, "segments": None}]}))
        self.assertIsNone(ledger_summary({"ledgers": []}))


class ZooKeeperTreeTest(unittest.TestCase):
    def test_live_dump(self):
        from pulsarlab.logic import parse_zk_dump, zk_tree
        t = zk_tree(parse_zk_dump(fixture("zk_dump.txt")), "lab/demo")
        self.assertEqual([(b["id"], b["session"]) for b in t["brokers"]],
                         [("172.19.0.10:8080", "0x300094f269b0006"), ("172.19.0.9:8080", "0x200094f26a10003")])
        self.assertEqual([b["id"] for b in t["bookies"]], ["bookie-1:3181", "bookie-2:3181", "bookie-3:3181"])
        self.assertEqual(t["bookies"][2]["session"], "0x100094f2ea50002")
        self.assertEqual(t["bookies_readonly"], [])
        # Only the lab namespace's bundles; the broker's own heartbeat namespaces are not listed.
        self.assertEqual(len(t["bundles"]), 5)
        b = t["bundles"][0]
        self.assertEqual((b["range"], b["session"], b["owner"]),
                         ("0x20000000_0x30000000", "0x300094f269b0006", "172.19.0.10:8080"))

    def test_readonly_bookie_and_unmatched_owner(self):
        from pulsarlab.logic import zk_tree
        sessions = {"0x1": {"expire": None, "paths": ["/ledgers/available/readonly/bookie-2:3181"]},
                    "0x2": {"expire": 5, "paths": ["/namespace/lab/demo/0x00000000_0x10000000"]}}
        t = zk_tree(sessions, "lab/demo", lambda x: x.split(":")[0])
        self.assertEqual(t["bookies"], [])
        self.assertEqual(t["bookies_readonly"][0]["name"], "bookie-2")
        self.assertIsNone(t["bundles"][0]["owner"])  # no registration in that session: unknown

    def test_live_srvr_and_mntr(self):
        from pulsarlab.logic import parse_mntr, parse_srvr_stats
        s = parse_srvr_stats(fixture("zk_srvr.txt"))
        self.assertEqual(s, {"mode": "leader", "zxid": "0x500001825", "connections": 4, "znodes": 164,
                             "epoch": 5, "counter": 0x1825})
        self.assertEqual(parse_srvr_stats("This ZooKeeper instance is not currently serving requests"), {})
        m = parse_mntr(fixture("zk_mntr.txt"))
        self.assertEqual((m["server_state"], m["ephemerals_count"], m["num_alive_connections"]), ("follower", 18.0, 6.0))


class BookieNodeTest(unittest.TestCase):
    def test_live_state_and_metrics(self):
        from pulsarlab.logic import bookie_adds, bookie_mode
        self.assertEqual(bookie_mode(fixture("bookie_state.json")),
                         {"mode": "RW", "running": True, "shutting_down": False})
        self.assertEqual(bookie_mode({"readOnly": True})["mode"], "RO")
        for bad in ({}, None, {"readOnly": None}, {"readOnly": "false"}):  # no mode is an error, not a mode
            with self.assertRaises(ValueError):
                bookie_mode(bad)
        self.assertEqual(bookie_adds(fixture("bookie_metrics.txt")), 16927)  # success="true" only
        self.assertIsNone(bookie_adds("jvm_threads_current 12\n"))

    def test_counter_rate(self):
        from pulsarlab.logic import counter_rate

        def r(total, start=7.0, mono=15.0):
            return {"total": total, "start": start, "mono": mono}
        prev = {"total": 100, "start": 7.0, "mono": 10.0}
        self.assertIsNone(counter_rate(None, r(100)))  # first reading
        self.assertEqual(counter_rate(prev, r(160)), 12.0)
        self.assertIsNone(counter_rate(prev, r(40)))  # went back
        self.assertIsNone(counter_rate({**prev, "total": None}, r(40)))
        self.assertIsNone(counter_rate(prev, r(None)))
        self.assertIsNone(counter_rate(prev, r(160, mono=9.0)))  # no forward interval

    def test_restart_past_old_total_is_not_a_rate(self):
        # finding 34: a restarted bookie whose counter passed the old total before the next read
        from pulsarlab.logic import counter_rate, process_start
        prev = {"total": 100, "start": 7.0, "mono": 10.0}
        self.assertIsNone(counter_rate(prev, {"total": 500, "start": 12.0, "mono": 15.0}))
        self.assertIsNone(counter_rate(prev, {"total": 500, "start": None, "mono": 15.0}))  # identity unknown
        self.assertEqual(process_start("process_start_time_seconds{} 1.796638423455E9\n"), 1796638423.455)
        self.assertIsNone(process_start("jvm_threads_current 12\n"))


class LiteInternalsTest(unittest.TestCase):
    def test_history_frames_drop_ledger_chains(self):
        f = {"t": 1, "cluster": {"partitions": [], "internals": {"ledgers": [{"n": 0}], "bookies": []}}}
        out = lite(f)
        self.assertIsNone(out["cluster"]["internals"]["ledgers"])
        self.assertTrue(out["cluster"]["internals"]["ledgers_dropped"])
        self.assertEqual(out["cluster"]["internals"]["bookies"], [])
        self.assertEqual(f["cluster"]["internals"]["ledgers"], [{"n": 0}])  # original untouched


# ---- regressions for the round 1 audit (observer) ----------------------------------

class ConflictingOwnershipTest(unittest.TestCase):
    """Finding 5: two brokers reporting one bundle used to become owner = the alphabetically first."""

    def test_both_holders_kept_and_no_single_owner(self):
        from pulsarlab.logic import CONFLICT
        st = bundle_states([R1], ["broker-1", "broker-2"], {"broker-1": {R1}, "broker-2": {R1}})
        self.assertEqual((st[R1]["state"], st[R1]["owner"], st[R1]["holders"]), (CONFLICT, None, ["broker-1", "broker-2"]))
        p = partition_state(R1, st)
        self.assertEqual((p["state"], p["owner"], p["holders"]), (CONFLICT, None, ["broker-1", "broker-2"]))
        self.assertNotEqual(p["state"], OWNED)  # anything requiring OWNED (runs, stats) is blocked

    def test_events_say_conflict_then_resolution(self):
        from pulsarlab.logic import CONFLICT
        a = [part(0, OWNED, "broker-1")]
        b = [{**part(0, CONFLICT, None, "broker-1"), "holders": ["broker-1", "broker-2"]}]
        msgs = owner_events(a, b)
        self.assertEqual(len(msgs), 1)
        self.assertIn("conflicting ownership reports: broker-1, broker-2", msgs[0])
        self.assertEqual(owner_events(b, b), [])
        self.assertEqual(owner_events(b, [part(0, OWNED, "broker-2")]),
                         ["partition 0: observed owner change broker-1 -> broker-2 (after conflicting reports)"])

    def test_single_holder_is_owned(self):
        st = bundle_states([R1], ["broker-1", "broker-2"], {"broker-1": {R1}, "broker-2": set()})
        self.assertEqual(st[R1]["holders"], ["broker-1"])


INV1 = {"partitions_known": True, "count": 1, "error": None, "read_at": 100.0}
INV = {"partitions_known": True, "count": 4, "error": None, "read_at": 100.0}


def owned_part(n=3, **kw):
    return {"n": n, "state": OWNED, "owner": "broker-1", "rate_in": None, "rate_out": None, "publishers": None,
            "consumers": None, "unacked": None, "blocked": None, "backlog": 7, "stats_read_at": 100.0,
            "stats_from": None, "stats_error": None, "fresh": False, "subs": [{"name": "old"}], "subs_read_at": 90.0,
            "subs_generated_after": None, "subs_error": None, **kw}


class TopicStatsTest(unittest.TestCase):
    """Findings 8, 10, 17, 37: stats from the owner's /metrics and broker-stats snapshot only."""
    PREFIX = "persistent://lab/demo/orders-partition-"

    def test_live_metrics(self):
        from pulsarlab.logic import topic_metrics
        got = topic_metrics(fixture("broker_metrics.txt"), self.PREFIX, "lab")
        self.assertEqual(sorted(got), [1, 3])  # only partitions loaded on this broker; healthcheck topic ignored
        v = got[3]
        self.assertEqual((v["publishers"], v["consumers"], v["backlog"], v["unacked"], v["blocked"], v["missing"]),
                         (2, 2, 0, 0, False, []))
        self.assertIsInstance(v["rate_in"], float)

    def test_listed_without_fields_is_unknown_not_zero(self):
        # finding 8: an empty stats reply became a fresh partition with zero backlog and no clients
        from pulsarlab.logic import partition_stats, topic_metrics
        text = 'pulsar_storage_size{cluster="lab",namespace="lab/demo",topic="persistent://lab/demo/orders-partition-3"} 5\n'
        got = topic_metrics(text, self.PREFIX, "lab")
        self.assertEqual(got[3]["backlog"], None)
        self.assertIn("pulsar_subscription_back_log", got[3]["missing"])
        p = owned_part()
        partition_stats(p, {"broker-1": {"parts": got, "read_at": 200.0, "error": None}}, {})
        self.assertFalse(p["fresh"])
        self.assertIsNone(p["backlog"])  # the owner says nothing about it now: not the old 7
        self.assertEqual((p["rate_in"], p["consumers"], p["publishers"]), (None, None, None))
        self.assertIn("pulsar_rate_in", p["stats_error"])

    def test_not_listed_and_unreadable_keep_old_reading_with_its_time(self):
        from pulsarlab.logic import partition_stats, total_backlog
        p = owned_part()
        partition_stats(p, {"broker-1": {"parts": {}, "read_at": 200.0, "error": None}},
                        {"broker-1": {"consumers": None, "error": "broker-stats/topics: timeout"}})
        self.assertEqual((p["fresh"], p["backlog"], p["stats_read_at"]), (False, 7, 100.0))
        self.assertIn("does not list it", p["stats_error"])
        self.assertEqual((p["subs"], p["subs_read_at"]), ([{"name": "old"}], 90.0))
        self.assertIn("timeout", p["subs_error"])
        self.assertIsNone(total_backlog([p], INV, now_mono=200.0, max_age=4))

    def test_not_owned_is_not_read(self):
        from pulsarlab.logic import CONFLICT, partition_stats
        p = owned_part(state=CONFLICT, owner=None)
        partition_stats(p, {"broker-1": {"parts": {3: {}}, "read_at": 1.0, "error": None}}, {})
        self.assertIn("conflict", p["stats_error"])
        self.assertFalse(p["fresh"])

    def test_fresh_reading(self):
        from pulsarlab.logic import partition_stats, topic_metrics, total_backlog
        got = topic_metrics(fixture("broker_metrics.txt"), self.PREFIX, "lab")
        snap = {"consumers": {3: [{"name": "consumer-1", "permits": 5, "unacked": 0, "blocked": False,
                                   "ranges": None, "draining": None}]}, "read_at": 200.0, "generated_after": 150.0}
        p = owned_part()
        partition_stats(p, {"broker-1": {"parts": got, "read_at": 200.0, "mono": 50.0, "error": None}},
                        {"broker-1": snap})
        self.assertTrue(p["fresh"])
        self.assertEqual((p["backlog"], p["stats_read_at"], p["stats_from"], p["stats_error"]), (0, 200.0, "broker-1", None))
        self.assertEqual((p["subs"][0]["name"], p["subs_generated_after"]), ("consumer-1", 150.0))
        self.assertIsNone(p["subs"][0]["ranges"])  # Key_Shared ranges are not in any safe reading
        self.assertEqual(total_backlog([{**p, "n": 0}], INV1, now_mono=51.0, max_age=4), 0)

    def test_hung_collector_does_not_make_new_backlog_points(self):
        # finding 10: a fresh flag frozen by a hung collector produced new backlog values every tick
        from pulsarlab.logic import total_backlog
        p = {"n": 0, "fresh": True, "backlog": 5, "stats_read_mono": 100.0}
        self.assertEqual(total_backlog([p], INV1, now_mono=103.0, max_age=4), 5)
        self.assertIsNone(total_backlog([p], INV1, now_mono=110.0, max_age=4))
        self.assertIsNone(total_backlog([p], INV1, now_mono=99.0, max_age=4))  # from the future: not fresh
        two = {**INV1, "count": 2}
        self.assertIsNone(total_backlog([p, {"n": 1, "fresh": True, "backlog": 1, "stats_read_mono": None}], two,
                                        now_mono=101.0, max_age=4))
        self.assertIsNone(total_backlog([], INV1, now_mono=1.0, max_age=4))

    def test_incomplete_inventory_has_no_total(self):  # audit 3 #1: the reproduction
        from pulsarlab.logic import total_backlog
        kept = [{"n": n, "fresh": True, "backlog": 0, "stats_read_mono": 100.0} for n in range(4)]
        self.assertEqual(total_backlog(kept, {**INV1, "count": 4}, now_mono=101.0, max_age=4), 0)
        failed = {"partitions_known": False, "count": None, "error": "URLError: timed out", "read_at": 90.0}
        self.assertIsNone(total_backlog(kept, failed, now_mono=101.0, max_age=4))  # retained list, count failed
        self.assertIsNone(total_backlog(kept, {**INV1, "count": 5}, now_mono=101.0, max_age=4))  # a partition missing
        self.assertIsNone(total_backlog(kept, None, now_mono=101.0, max_age=4))

    def test_live_broker_stats_consumers(self):
        from pulsarlab.logic import broker_stats_consumers
        got = broker_stats_consumers(fixture("broker_stats_topics.json"), "lab/demo", self.PREFIX, "lab")
        self.assertEqual(sorted(got), [1, 3])
        self.assertEqual(sorted(c["name"] for c in got[3]), ["consumer-1", "consumer-2"])
        self.assertIsInstance(got[3][0]["permits"], int)
        self.assertEqual(broker_stats_consumers({}, "lab/demo", self.PREFIX, "lab"), {})
        with self.assertRaises(ValueError):
            broker_stats_consumers([], "lab/demo", self.PREFIX, "lab")
        bad = {"lab/demo": {"0x0_0x1": {"persistent": {self.PREFIX + "0": {"publishers": []}}}}}
        with self.assertRaises(ValueError):  # schema change: an error, not "no consumers"
            broker_stats_consumers(bad, "lab/demo", self.PREFIX, "lab")
        no_sub = {"lab/demo": {"0x0_0x1": {"persistent": {self.PREFIX + "0": {"subscriptions": {}}}}}}
        self.assertEqual(broker_stats_consumers(no_sub, "lab/demo", self.PREFIX, "lab"), {0: []})

    def test_snapshot_age_from_observed_changes(self):
        from pulsarlab.logic import snapshot_seen
        s = snapshot_seen(None, "a", 10.0)
        self.assertIsNone(s["generated_after"])  # age unknown until a rebuild is seen
        s = snapshot_seen(s, "a", 11.0)
        self.assertIsNone(s["generated_after"])
        s = snapshot_seen(s, "b", 12.0)
        self.assertEqual(s["generated_after"], 11.0)
        s = snapshot_seen(s, "b", 70.0)
        self.assertEqual(s["generated_after"], 11.0)  # unchanged content never claims to be newer


class ObserverReadPathTest(unittest.TestCase):
    """Finding 37: the observer must not call broker endpoints that validate topic ownership with
    readOnly(false) or read topic policies; finding 38: health checks must not write."""
    LAB = Path(__file__).resolve().parent.parent / "pulsarlab" / "lab.py"
    COMPOSE = Path(__file__).resolve().parent.parent / "docker-compose.yml"

    def test_no_assigning_topic_reads(self):
        src = self.LAB.read_text()
        for bad in ("/stats", "/internalStats", "/internal-info", "partitioned-stats", "partitioned-internalStats",
                    "lookup/v2/topic/persistent/{NS}/{TOPIC_NAME}-partition-{n}\""):
            self.assertNotIn(bad, src.replace("broker-stats/topics", ""), bad)

    def test_health_checks_are_passive(self):
        compose = self.COMPOSE.read_text()
        tests = "\n".join(line for line in compose.splitlines() if "test:" in line)
        self.assertNotIn("bookiesanity", tests)
        self.assertNotIn("brokers/health", tests)
        self.assertIn("api/v1/bookie/state", tests)
        self.assertIn("brokers/ready", tests)


class ProducerConfigTest(unittest.TestCase):
    """Finding 33: the producer settings the page describes are the ones passed to the client."""

    def test_config_is_what_is_passed_and_batching_is_explicit(self):
        import ast
        tree = ast.parse(ObserverReadPathTest.LAB.read_text())
        cfg = next(n.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
                   and any(getattr(t, "id", None) == "PRODUCER_CONFIG" for t in n.targets))
        keys = [k.value for k in cfg.keys]
        self.assertIn("batching_enabled", keys)
        self.assertIs(cfg.values[keys.index("batching_enabled")].value, False)
        calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "create_producer"]
        self.assertEqual(len(calls), 1)
        (call,) = calls
        self.assertEqual([kw.arg for kw in call.keywords], [None])  # only **PRODUCER_CONFIG
        self.assertEqual(call.keywords[0].value.id, "PRODUCER_CONFIG")
        self.assertIn('"producer_config": PRODUCER_CONFIG', ObserverReadPathTest.LAB.read_text())


class ZooKeeperRepliesTest(unittest.TestCase):
    """Finding 14: denied, truncated or foreign replies were read as no sessions / no connections."""
    DENIED = "dump is not executed because it is not in the whitelist.\n"

    def test_denials_and_garbage_raise(self):
        from pulsarlab.logic import ZkReplyError, cons_sessions, parse_mntr, parse_srvr_stats, parse_zk_dump
        for fn, cmd in ((parse_zk_dump, "dump"), (cons_sessions, "cons"), (parse_mntr, "mntr"), (parse_srvr_stats, "srvr")):
            with self.assertRaises(ZkReplyError, msg=cmd):
                fn(self.DENIED.replace("dump", cmd))
            with self.assertRaises(ZkReplyError, msg=cmd):
                fn("<html>proxy error</html>")
        with self.assertRaises(ZkReplyError):
            cons_sessions("")

    def test_truncated_dump_raises(self):
        from pulsarlab.logic import ZkReplyError, parse_zk_dump
        full = ZooKeeperWordsTest.DUMP
        with self.assertRaises(ZkReplyError):
            parse_zk_dump(full[:full.index("Connections dump")])
        with self.assertRaises(ZkReplyError):
            parse_zk_dump("SessionTracker dump:\nSession Sets (0)/(0):\n")

    def test_not_serving_is_its_own_answer(self):
        from pulsarlab.logic import ZK_NOT_SERVING, parse_mntr, parse_srvr_stats
        self.assertEqual(parse_mntr(ZK_NOT_SERVING + "\n"), {})
        self.assertEqual(parse_srvr_stats(ZK_NOT_SERVING), {})

    def test_live_cons_line_with_own_connection(self):
        from pulsarlab.logic import cons_sessions
        t = (" /192.0.2.12:54568[0](queued=0,recved=1,sent=0)\n"
             " /192.0.2.11:48886[1](queued=0,recved=702,sent=2103,sid=0x1000b0f09940006,lop=EXIS,est=1)\n")
        self.assertEqual(cons_sessions(t), {"0x1000b0f09940006"})


class ZooKeeperQuorumTest(unittest.TestCase):
    """Finding 15: a member the lab cannot reach is not a member that is down."""

    def m(self, reachable=True, serving=True, state="follower"):
        return {"reachable": reachable, "serving": serving, "state": state}

    def test_tri_state(self):
        from pulsarlab.logic import zk_quorum
        unreachable = self.m(False, None, "unreachable")
        self.assertIsNone(zk_quorum([unreachable] * 3, 3))  # observer cut off: unknown, not lost
        self.assertIsNone(zk_quorum([unreachable, unreachable, self.m()], 3))
        self.assertTrue(zk_quorum([unreachable, unreachable, self.m(state="leader")], 3))
        not_serving = self.m(True, False, "not serving")
        self.assertFalse(zk_quorum([not_serving, not_serving, unreachable], 3))
        self.assertIsNone(zk_quorum([not_serving, unreachable, unreachable], 3))
        self.assertFalse(zk_quorum([not_serving, not_serving, self.m(state="leader")], 3))
        self.assertTrue(zk_quorum([self.m(state="standalone")], 1))


class ZooKeeperStatsTest(unittest.TestCase):
    """Finding 16: missing mntr metrics were shown as 0."""

    def test_missing_is_none(self):
        from pulsarlab.logic import zk_stats
        s = zk_stats({"server_state": "leader", "znode_count": 151.0})
        self.assertEqual((s["znodes"], s["sessions"], s["outstanding"], s["latency_ms"]), (151, None, None, None))
        self.assertIn("global_sessions", s["stats_error"])
        full = zk_stats({"znode_count": 1.0, "global_sessions": 2.0, "outstanding_requests": 0.0, "avg_latency": 0.5})
        self.assertEqual((full["outstanding"], full["latency_ms"], full["stats_error"]), (0, 0.5, None))


class ZooKeeperClockTest(unittest.TestCase):
    """Suspected clock issue: the dump's printed time zone was stripped and the time read as UTC."""

    def test_zone_is_read(self):
        from pulsarlab.logic import zk_date
        self.assertEqual(zk_date("Sun Dec 06 06:04:08 GMT 2026"), 1796537048.0)
        self.assertEqual(zk_date("Sun Dec 06 06:04:08 UTC 2026"), 1796537048.0)
        self.assertEqual(zk_date("Sun Dec 06 11:34:08 GMT+05:30 2026"), 1796537048.0)
        self.assertEqual(zk_date("Sun Dec 06 01:04:08 GMT-05:00 2026"), 1796537048.0)
        self.assertIsNone(zk_date("Sun Dec 06 07:04:08 CET 2026"))  # ambiguous abbreviation: unknown
        self.assertIsNone(zk_date("garbage"))

    def test_dump_marks_unreadable_expiry(self):
        from pulsarlab.logic import parse_zk_dump
        s = parse_zk_dump(ZooKeeperWordsTest.DUMP.replace("06:04:08 GMT", "07:04:08 CET"))
        self.assertIsNone(s["0x10a"]["expire"])
        self.assertIn("CET", s["0x10a"]["expire_error"])
        self.assertEqual(s["0x10b"]["expire_error"], None)


class PlacementTest(unittest.TestCase):
    """Finding 28: ensemble metadata is placement; with E > Qw not every member gets an entry."""

    def test_write_set_round_robin(self):
        from pulsarlab.logic import write_set
        ens = ["b1", "b2", "b3"]
        self.assertEqual(write_set(ens, 0, 2), ["b1", "b2"])
        self.assertEqual(write_set(ens, 1, 2), ["b2", "b3"])
        self.assertEqual(write_set(ens, 2, 2), ["b3", "b1"])
        self.assertEqual(write_set(ens[:2], 5, 2), ["b2", "b1"])
        self.assertIsNone(write_set(ens, 0, None))
        self.assertIsNone(write_set(ens, 0, 4))
        self.assertIsNone(write_set([], 0, 1))

    def test_ensemble_order_kept(self):
        md = fixture("ledger_metadata.json")["15610"]
        self.assertEqual(ensemble_for_entry(md["allEnsembles"], 0), ["bookie-3:3181", "bookie-2:3181"])


class LedgerMetadataTest(unittest.TestCase):
    """Findings 32 and 37: ledgers come from BookKeeper metadata; state only from the metadata."""

    def test_tags_and_view(self):
        from pulsarlab.logic import ledger_tags, ledger_view, managed_ledger_name
        data = fixture("ledger_metadata.json")["15610"]
        cur = fixture("ledger_metadata_cursor.json")["16"]
        tags = ledger_tags(data)
        self.assertEqual((tags["managed_ledger"], tags["cursor"], tags["error"]),
                         (managed_ledger_name("lab/demo", "orders-partition-0"), None, None))
        self.assertEqual(ledger_tags(cur)["cursor"], "lab")
        self.assertEqual(ledger_tags({})["managed_ledger"], None)
        self.assertTrue(ledger_tags({})["error"])
        v = ledger_view(data, lambda x: x.split(":")[0])
        self.assertEqual((v["id"], v["state"], v["open"], v["entries"], v["size"], v["Qw"]),
                         (15610, "OPEN", True, None, None, 2))  # an open ledger's count is not in its metadata
        closed = ledger_view({**data, "state": "CLOSED", "lastEntryId": 4999, "length": 123})
        self.assertEqual((closed["open"], closed["entries"], closed["size"]), (False, 5000, 123))
        self.assertIsNone(ledger_view({**data, "state": "IN_RECOVERY"})["open"])

    def test_schema_omissions_raise(self):
        from pulsarlab.logic import ledger_view
        data = fixture("ledger_metadata.json")["15610"]
        for k in ("allEnsembles", "state", "writeQuorumSize", "ledgerId"):
            with self.assertRaises(ValueError, msg=k):
                ledger_view({x: y for x, y in data.items() if x != k})
        with self.assertRaises(ValueError):
            ledger_view({**data, "allEnsembles": {}})

    def test_partition_ledgers(self):
        from pulsarlab.logic import ledger_summary, partition_ledgers
        def v(i, state):
            return {"id": i, "state": state, "segments": [{"first_entry": 0, "bookies": ["bookie-2", "bookie-1"]}],
                    "read_at": 5.0, "error": None}
        chain = partition_ledgers([v(12, "OPEN"), v(3, "CLOSED"), v(7, "CLOSED")],
                                  [{"name": "lab", "ledger": 16, "state": "OPEN", "read_at": 5.0, "error": None}], keep=2)
        self.assertEqual([x["id"] for x in chain["ledgers"]], [7, 12])
        self.assertEqual((chain["current_ledger"], chain["ledger_count"], chain["lac"], chain["state"]), (12, 3, None, None))
        self.assertEqual((chain["cursors"][0]["ledger"], chain["cursors"][0]["mark_delete_position"]), (16, None))
        self.assertEqual(ledger_summary(chain)["ensemble"], ["bookie-2", "bookie-1"])
        closed = partition_ledgers([v(3, "CLOSED")], [])
        self.assertIsNone(closed["current_ledger"])  # newest is not OPEN: no current ledger claimed
        empty = partition_ledgers([], [])
        self.assertEqual((empty["ledger_count"], empty["ledgers"], empty["current_ledger"]), (0, [], None))


class LiteRangesTest(unittest.TestCase):
    def test_unknown_ranges_stay_unknown(self):
        f = {"cluster": {"partitions": [{"subs": [{"ranges": None}, {"ranges": [[1, 2]]}]}, {"subs": None}]}}
        parts = lite(f)["cluster"]["partitions"]
        self.assertEqual([c["ranges"] for c in parts[0]["subs"]], [None, []])
        self.assertIsNone(parts[1]["subs"])


class ProcessDownQuorumTest(unittest.TestCase):
    def test_unreachable_member_counts_only_with_docker_read_back(self):
        from pulsarlab import logic
        now = 1000.0
        faults = [{"label": "zk1", "kind": "stop", "phase": "active", "verified_at": 990.0, "check": None},
                  {"label": "zk2", "kind": "stop", "phase": "active", "verified_at": 900.0, "check": {"at": 995.0, "ok": True}},
                  {"label": "zk3", "kind": "delay", "phase": "active", "verified_at": 999.0}]
        down = logic.process_down(faults, now, 0.5)
        self.assertEqual(sorted(down), ["zk1", "zk2"])
        self.assertEqual(down["zk1"]["age_s"], 10.5)
        members = [{"name": "zk1", "serving": None, "process_down": down["zk1"]},
                   {"name": "zk2", "serving": None, "process_down": down["zk2"]},
                   {"name": "zk3", "serving": False}]
        self.assertIs(logic.zk_quorum(members, 3), False)
        members[0]["process_down"] = members[1]["process_down"] = None  # merely unreachable: may be serving
        self.assertIsNone(logic.zk_quorum(members, 3))

    def test_stale_or_failed_read_back_is_not_evidence(self):
        from pulsarlab import logic
        f = [{"label": "zk1", "kind": "stop", "phase": "active", "verified_at": 900.0},
             {"label": "zk2", "kind": "kill", "phase": "active", "verified_at": 999.0, "check": {"at": 999.0, "ok": False}}]
        self.assertEqual(logic.process_down(f, 1000.0, 0.0), {})

    def test_latest_check_unread_or_failed_makes_it_unknown(self):
        """Audit 2 finding 8: an earlier injection verification does not survive a later failed
        or unread check."""
        from pulsarlab import logic
        for ok in (None, False):
            f = [{"label": "zk1", "kind": "stop", "phase": "active", "verified_at": 995.0,
                  "check": {"at": 999.0, "ok": ok, "error": "docker inspect timed out"}}]
            self.assertEqual(logic.process_down(f, 1000.0, 0.0), {}, ok)

    def test_age_is_measured_and_future_is_not_fresh(self):
        """Audit 2 findings 8 and 27: evidence ages on the lab's monotonic clock after the list is
        received; a read-back stamped after the list itself is from the future."""
        from pulsarlab import logic
        f = [{"label": "zk1", "kind": "stop", "phase": "active", "verified_at": 995.0, "check": None}]
        self.assertIn("zk1", logic.process_down(f, 1000.0, 5.0))
        self.assertEqual(logic.process_down(f, 1000.0, 30.0), {})  # the list itself has aged
        self.assertEqual(logic.process_down([{**f[0], "verified_at": 1003.0}], 1000.0, 0.0), {})
        self.assertEqual(logic.process_down(f, None, 0.0), {})  # undated list: nothing is current


class LockCheckTest(unittest.TestCase):
    """Audit 2 finding 6: a claim and a lock are two dated observations."""
    IDS = {"broker-1": "192.0.2.1:8080", "broker-2": "192.0.2.2:8080"}
    CLAIMS = {"broker-1": {"at": 1000.5, "mono": 50.5}, "broker-2": {"at": 1000.6, "mono": 50.6}}

    def states(self):
        return {r: {"state": "owned", "owner": o, "last_owner": o, "holders": [o]}
                for r, o in (("a", "broker-1"), ("b", "broker-2"), ("c", "broker-1"))}

    def test_claim_without_the_lock_is_unlocked(self):
        from pulsarlab import logic
        locks = [{"range": "a", "owner_id": "192.0.2.2:8080"}, {"range": "b", "owner_id": "192.0.2.2:8080"}]
        out = logic.lock_check(self.states(), locks, {"at": 998.0, "mono": 48.0}, self.CLAIMS, self.IDS, 51.0, 6.0)
        a = out["a"]
        self.assertEqual((a["state"], a["claimed_by"], a["owner"], a["lock_owner"]),
                         ("unlocked", "broker-1", None, "broker-2"))
        self.assertEqual((a["claim_read_at"], a["lock_read_at"], a["claim_lock_gap_s"]), (1000.5, 998.0, 2.5))
        self.assertNotIn("serving", json.dumps(a))
        self.assertEqual(out["b"]["state"], "owned")
        self.assertEqual((out["c"]["state"], out["c"]["lock_owner"], out["c"]["lock_listed"]), ("unlocked", None, False))

    def test_stale_future_or_missing_dump_decides_nothing(self):
        from pulsarlab import logic
        locks = [{"range": "a", "owner_id": "192.0.2.2:8080"}]
        for lk, read in ((None, None), (locks, {"at": 980.0, "mono": 30.0}),  # too old
                         (locks, {"at": 1002.0, "mono": 52.0}),  # from the future (audit 2 finding 27)
                         (locks, {"at": 1000.0, "mono": None})):  # age not measurable
            out = logic.lock_check(self.states(), lk, read, self.CLAIMS, self.IDS, 51.0, 6.0)
            self.assertEqual((out["a"]["state"], out["a"]["lock_known"], out["a"]["lock_owner"]), ("owned", False, None))


# ---- observer regressions (audit round 2) ------------------------------------------------


def lab_module():
    from tests.test_convo import load_lab
    return load_lab()


class ReplyValidationTest(unittest.TestCase):
    """Audit 2 finding 7: invalid successful replies are errors, never empty measured state."""

    def test_ownership_replies(self):
        from pulsarlab.logic import owned_namespaces
        for bad in (None, [], "x", {"lab/demo/0x0_0x1": None}, {"lab/demo/0x0_0x1": {}},
                    {"lab/demo/0x0_0x1": {"is_active": "true"}}):
            with self.assertRaises(ValueError, msg=bad):
                owned_namespaces(bad, "lab/demo")
        got = owned_namespaces({"lab/demo/0x0_0x1": {"is_active": True}, "lab/demo/0x1_0x2": {"is_active": False},
                                "pulsar/192.0.2.9:8080/0x0_0x1": {}}, "lab/demo")
        self.assertEqual(got, {"0x0_0x1"})
        self.assertEqual(owned_namespaces({}, "lab/demo"), set())  # a real empty object: owns nothing

    def test_owned_by_read_null_is_an_error(self):
        from unittest import mock
        mod = lab_module()
        lab = mod.Lab.__new__(mod.Lab)
        with mock.patch.object(mod, "http_json", return_value=None):
            got = lab.owned_by_read("192.0.2.9:8080")
        self.assertIsNone(got["owned"])
        self.assertIn("not an object", got["error"])
        with mock.patch.object(mod, "http_json", return_value={"lab/demo/0x0_0x1": {"broker_assignment": "shared"}}):
            self.assertIsNone(lab.owned_by_read("192.0.2.9:8080")["owned"])  # no is_active: not assumed true

    def test_admin_lists(self):
        from pulsarlab import logic
        for fn, bad in ((logic.broker_list, None), (logic.broker_list, [None]), (logic.bundle_ranges, None),
                        (logic.bundle_ranges, {"boundaries": ["0x0"]}),
                        (logic.bundle_ranges, {"boundaries": ["0x00000000", "0xffffffff"], "numBundles": 2}),
                        # audit 3 #20: not hex, not ascending, not covering the hash range
                        (logic.bundle_ranges, {"boundaries": ["zz", "aa"]}),
                        (logic.bundle_ranges, {"boundaries": ["0xffffffff", "0x00000000"]}),
                        (logic.bundle_ranges, {"boundaries": ["0x00000000", "0x80000000", "0x80000000", "0xffffffff"]}),
                        (logic.bundle_ranges, {"boundaries": ["0x00000000", "0x80000000"]}),
                        (logic.bundle_ranges, {"boundaries": ["0x00000000", "0x1ffffffff"]}),
                        (logic.bundle_ranges, {"boundaries": ["0x00000000", "0xffffffff"], "numBundles": True}),
                        (logic.partition_count, None), (logic.partition_count, {"partitions": True}),
                        (logic.ledger_ids, None), (logic.ledger_ids, {"x": None}),
                        (logic.bookie_list, None), (logic.bookie_list, ["bookie-1:3181"])):
            with self.assertRaises(ValueError, msg=(fn, bad)):
                fn(bad)
        self.assertEqual(logic.broker_list([]), [])
        self.assertEqual(logic.bundle_ranges({"boundaries": ["0x00000000", "0xffffffff"], "numBundles": 1}),
                         ["0x00000000_0xffffffff"])
        self.assertEqual(logic.partition_count({"partitions": 0}), 0)
        self.assertEqual(logic.bookie_list({"bookie-2:3181": None, "bookie-1:3181": "bookie-1"}),  # live shape
                         ["bookie-1:3181", "bookie-2:3181"])

    def test_dump_headings_without_bodies_raise(self):
        from pulsarlab.logic import ZkReplyError, parse_zk_dump
        with self.assertRaises(ZkReplyError):
            parse_zk_dump("SessionTracker dump:\nephemeral nodes dump:\nConnections dump:\n")
        full = ZooKeeperWordsTest.DUMP
        with self.assertRaises(ZkReplyError):  # a session line lost from a listing
            parse_zk_dump(full.replace("\t0x10c\n", "", 1))
        with self.assertRaises(ZkReplyError):  # no connection at all, not even the observer's
            parse_zk_dump(full.replace("Connections Sets (1)/(2)", "Connections Sets (0)/(0)").split("2 expire at Sun Dec 06 06:04:40")[0])
        self.assertGreaterEqual(len(parse_zk_dump(fixture_text("zk_dump.txt"))), 19)  # the live capture still parses

    def test_bookie_disk(self):
        from pulsarlab.logic import bookie_disk
        self.assertEqual(bookie_disk(fixture("bookie_info.json"))["total_bytes"] > 0, True)
        for bad in (None, {}, {"freeSpace": 1}, {"freeSpace": -1, "totalSpace": 2}, {"freeSpace": 1.5, "totalSpace": 2}):
            with self.assertRaises(ValueError):
                bookie_disk(bad)


def fixture_text(name):
    return (Path(__file__).parent / "fixtures" / name).read_text()


class NonFiniteTest(unittest.TestCase):
    """Audit 2 finding 24: NaN and Infinity are rejected with field errors, never serialized."""
    PREFIX = "persistent://lab/demo/orders-partition-"

    def test_nan_rates_are_invalid_not_fresh(self):
        from pulsarlab.logic import partition_stats, topic_metrics
        t = "\n".join(f'{m}{{topic="{self.PREFIX}0"{lab}}} {v}' for m, lab, v in (
            ("pulsar_rate_in", "", "NaN"), ("pulsar_rate_out", "", "+Inf"), ("pulsar_producers_count", "", "1"),
            ("pulsar_subscription_back_log", ',subscription="lab"', "0"),
            ("pulsar_subscription_consumers_count", ',subscription="lab"', "2")))
        got = topic_metrics(t, self.PREFIX, "lab")[0]
        self.assertEqual((got["rate_in"], got["rate_out"], got["invalid"]), (None, None, ["pulsar_rate_in", "pulsar_rate_out"]))
        p = {"n": 0, "state": "owned", "owner": "broker-1"}
        partition_stats(p, {"broker-1": {"parts": {0: got}, "read_at": 1.0, "error": None}}, {})
        self.assertFalse(p["fresh"])
        self.assertIn("non-finite", p["stats_error"])
        json.dumps(p, allow_nan=False)

    def test_strict_json_both_ways(self):
        from pulsarlab.logic import loads_strict
        for raw in ('{"a": NaN}', '[Infinity]', '{"a": -Infinity}'):
            with self.assertRaises(ValueError):
                loads_strict(raw)
        mod = lab_module()
        with self.assertRaisesRegex(ValueError, r"\$\.frames\[0\]\.backlog"):
            mod.to_json({"frames": [{"backlog": float("nan")}]})
        self.assertEqual(json.loads(mod.to_json({"s": {"b", "a"}})), {"s": ["a", "b"]})

    def test_mntr_and_counters(self):
        from pulsarlab.logic import bookie_adds, parse_mntr, process_start, zk_stats
        m = parse_mntr("zk_server_state\tleader\nzk_znode_count\tNaN\nzk_avg_latency\tInfinity\n")
        self.assertIsNone(zk_stats(m)["znodes"])
        self.assertIsNone(zk_stats(m)["latency_ms"])
        self.assertIsNone(bookie_adds('bookkeeper_server_ADD_ENTRY_count{success="true"} NaN\n'))
        self.assertIsNone(process_start("process_start_time_seconds +Inf\n"))


class NamesIdentityTest(unittest.TestCase):
    """Audit 2 finding 11: names come from current, dated evidence."""

    def test_reused_ip_takes_the_new_name(self):
        clock, ptr = [0.0], {"192.0.2.9": "pulsar-crashlab-broker-1.pulsar-crashlab_default"}

        def rev(ip):
            if ip not in ptr:
                raise OSError("no PTR")
            return ptr[ip]
        names = Names(forward=no_dns, reverse=rev, clock=lambda: clock[0], ttl=15)
        names.refresh(["192.0.2.9:8080"])
        self.assertEqual(names("192.0.2.9"), "broker-1")
        ptr["192.0.2.9"] = "pulsar-crashlab-broker-3.pulsar-crashlab_default"  # broker-1 gone, IP reused
        clock[0] = 1.0
        names.refresh(["192.0.2.9:8080"])  # current evidence replaces the old name at once
        self.assertEqual(names("192.0.2.9"), "broker-3")
        clock[0] = 20.0  # past the ttl the lookup itself asks again
        ptr["192.0.2.9"] = "pulsar-crashlab-broker-1.pulsar-crashlab_default"
        self.assertEqual(names("192.0.2.9:8080"), "broker-1")

    def test_k8s_forward_map_is_replaced_when_the_name_moves(self):
        fwd = {"pulsar-broker-1.x.svc": "10.42.0.15"}
        names = Names(forward=lambda h: fwd[h], reverse=lambda ip: (_ for _ in ()).throw(OSError("no PTR")))
        names.refresh(["pulsar-broker-1.x.svc:8080"])
        fwd["pulsar-broker-1.x.svc"] = "10.42.0.16"
        names.refresh(["pulsar-broker-1.x.svc:8080"])
        self.assertEqual(names("10.42.0.16"), "broker-1")
        self.assertEqual(names("10.42.0.15"), "10.42.0.15")  # the old address no longer names it

    def test_ambiguous_and_duplicate_names_stay_raw(self):
        fwd = {"pulsar-broker-1.a.svc": "10.0.0.5", "pulsar-broker-2.a.svc": "10.0.0.5"}
        names = Names(forward=lambda h: fwd[h], reverse=no_dns)
        names.refresh(["pulsar-broker-1.a.svc:8080", "pulsar-broker-2.a.svc:8080"])
        got = names.lookup("10.0.0.5:6650")
        self.assertEqual((got["name"], got["via"]), ("10.0.0.5", "ambiguous"))
        same = Names(forward=no_dns, reverse=lambda ip: "pulsar-crashlab-broker-1.pulsar-crashlab_default")
        self.assertEqual(same.label_all(["192.0.2.1:8080", "192.0.2.2:8080"]),
                         {"192.0.2.1:8080": "192.0.2.1", "192.0.2.2:8080": "192.0.2.2"})  # never merged


class LedgerMembershipTest(unittest.TestCase):
    """Audit 2 finding 14 and round 1 #32: unplaced metadata makes membership incomplete; the
    newest ledger CLOSED is told apart from the newest unknown."""

    def view(self, i, state):
        return {"id": i, "state": state, "segments": [{"first_entry": 0, "bookies": ["bookie-1"]}],
                "read_at": 5.0, "error": None}

    def test_kinds(self):
        from pulsarlab.logic import ledger_kind, ledger_tags
        import base64

        def md(**cm):
            return {"customMetadata": {k: base64.b64encode(v.encode()).decode() for k, v in cm.items()}}
        self.assertEqual(ledger_kind(ledger_tags(md(component="schema"))), "other")
        self.assertEqual(ledger_kind(ledger_tags(md(**{"pulsar/managed-ledger": "a/b/persistent/t"}))), "data")
        self.assertEqual(ledger_kind(ledger_tags({})), "unclassified")
        self.assertEqual(ledger_kind(ledger_tags({"customMetadata": {"pulsar/managed-ledger": "%%%"}})), "unclassified")
        self.assertEqual(ledger_kind(ledger_tags(md(component="managed-ledger"))), "unclassified")

    def test_newer_unresolved_ledger_hides_the_newest(self):
        from pulsarlab.logic import partition_ledgers
        c = partition_ledgers([self.view(5, "OPEN")], [], unresolved=[3, 9])
        self.assertIsNone(c["current_ledger"])
        self.assertIn("newer than 5", c["current_ledger_why"])
        self.assertEqual((c["ledger_count"], c["ledgers_seen"], c["unresolved"]), (None, 1, 2))
        c = partition_ledgers([self.view(5, "OPEN")], [], unresolved=[3])  # only older ones: newest still known
        self.assertEqual((c["current_ledger"], c["ledger_count"]), (5, None))

    def test_closed_unreadable_and_none_are_told_apart(self):
        from pulsarlab.logic import partition_ledgers
        self.assertIn("is CLOSED", partition_ledgers([self.view(5, "CLOSED")], [])["current_ledger_why"])
        self.assertIn("unreadable", partition_ledgers([{**self.view(5, None), "error": "x"}], [])["current_ledger_why"])
        self.assertIn("no listed ledger", partition_ledgers([], [])["current_ledger_why"])
        self.assertIn("could not be placed", partition_ledgers([], [], unresolved=[1])["current_ledger_why"])


class LedgerCatalogTest(unittest.TestCase):
    """Audit 2 findings 14 and 26: an incremental catalog with explicit coverage."""

    def setUp(self):
        import base64
        from unittest import mock
        self.mod = lab_module()
        self.lab = self.mod.Lab()
        self.lab.cluster = {"partitions": [{"n": 0}], "bookie_ids": []}
        base = fixture("ledger_metadata.json")["15610"]

        def md(lid, state="CLOSED", ml="lab/demo/persistent/orders-partition-0", component=None):
            cm = {} if ml is None and component is None else {
                **({"pulsar/managed-ledger": base64.b64encode(ml.encode()).decode()} if ml else {}),
                **({"component": base64.b64encode(component.encode()).decode()} if component else {})}
            return {**base, "ledgerId": lid, "state": state, "customMetadata": cm}
        self.mds = {1: md(1, component="schema", ml=None), 2: md(2), 3: md(3, ml=None),
                    4: md(4, "OPEN"), 5: md(5, ml="other/ns/persistent/t")}
        self.reads = []

        def meta(lid):
            self.reads.append(lid)
            return (self.mds[lid], None) if lid in self.mds else (None, "HTTPError: 404")
        self.patches = [mock.patch.object(self.lab, "ledger_metadata", side_effect=meta),
                        mock.patch.object(self.mod, "http_json", side_effect=lambda *a, **k: {str(i): None for i in self.mds})]
        for x in self.patches:
            x.start()

    def tearDown(self):
        for x in self.patches:
            x.stop()

    def test_unclassified_is_incomplete_and_rereads_are_incremental(self):
        got = self.lab.read_ledgers(None)
        d = got["detail"][0]
        self.assertEqual(sorted(self.reads), [1, 2, 3, 4, 5])
        self.assertEqual((d["ledgers_seen"], d["ledger_count"], d["unresolved"]), (2, None, 1))  # ledger 3: unplaced
        self.assertEqual(d["current_ledger"], 4)
        self.assertEqual(got["coverage"]["unclassified"], 1)
        self.reads.clear()
        self.lab.read_ledgers(None)
        self.assertEqual(self.reads, [4])  # only this topic's ledger that is not CLOSED is read again

    def test_read_budget_is_counted_as_pending(self):
        from unittest import mock
        with mock.patch.object(self.mod, "LEDGER_READS_PER_PASS", 2):
            got = self.lab.read_ledgers(None)
        self.assertEqual(self.reads, [5, 4])  # newest first
        self.assertEqual((got["coverage"]["pending"], got["coverage"]["read_this_pass"]), (3, 2))
        self.assertIsNone(got["detail"][0]["ledger_count"])
        self.assertIn("not read yet", got["detail"][0]["error"])

    def test_retention_limit_is_counted(self):
        from unittest import mock
        with mock.patch.object(self.mod, "LEDGER_CATALOG_MAX", 3):
            got = self.lab.read_ledgers(None)
        self.assertEqual(got["coverage"]["beyond_retention"], 2)
        self.assertEqual(sorted(self.lab.catalog), [3, 4, 5])


class WhereTest(unittest.TestCase):
    """Audit 2 finding 9: a route copied into samples and traces carries its reading time and error."""

    def setUp(self):
        self.mod = lab_module()
        self.lab = self.mod.Lab()
        self.lab.cluster = {"error": "", "partitions": [
            {"n": 0, "state": "owned", "owner": "broker-1", "last_owner": "broker-1", "bundle": "0x0_0x1",
             "bundle_read_at": 90.0, "claim_read_at": 99.0, "ownership_read_at": 99.5, "lock_known": True,
             "lock_owner": "broker-1", "lock_read_at": 98.0}]}

    def test_fresh_route_is_dated(self):
        w = self.lab.where(0)  # published just now
        self.assertEqual((w["owner"], w["owner_state"], w["owner_read_at"], w["owner_error"]),
                         ("broker-1", "owned", 99.0, None))

    def test_expired_route_is_unknown(self):
        import time
        src = self.lab.sources["admin"]
        src.gen = src.gen._replace(ok_mono=time.monotonic() - 60)  # published a minute ago
        w = self.lab.where(0)
        self.assertEqual((w["owner"], w["owner_state"], w["last_owner"]), (None, "unknown", "broker-1"))
        self.assertIn("ago", w["owner_error"])
        self.assertIsNone(self.lab.where(7)["owner"])  # not observed at all


class VersionTimesTest(unittest.TestCase):
    """Audit 2 finding 9 / round 1 #31: each version sub-reading keeps its own read time."""

    def test_each_part_has_its_own_time(self):
        from unittest import mock
        mod = lab_module()
        lab = mod.Lab()
        lab.cluster = {"broker_ids": ["192.0.2.1:8080"]}
        clock = iter(range(100, 200))
        with mock.patch.object(mod, "http_text", return_value='pulsar_version_info{version="4.0.14",commit="x"} 1'), \
                mock.patch.object(mod, "zk_word", side_effect=OSError("refused")), \
                mock.patch.object(mod.time, "time", side_effect=lambda: float(next(clock))), \
                mock.patch.object(mod, "OPS_URL", ""):
            got = lab.read_versions(None)
        (b,) = got["brokers"].values()
        self.assertIsNotNone(b["read_at"])
        self.assertNotEqual(b["read_at"], got["proxy"]["read_at"])
        self.assertTrue(all(z["read_at"] is None and z["err"] for z in got["zookeeper"].values()))


class ObserverTextTest(unittest.TestCase):
    """Audit 2 finding 6 / round 1 #13: no claim that a silent broker keeps its bundles."""

    def lab(self):
        mod = lab_module()
        lab = mod.Lab.__new__(mod.Lab)
        import collections
        import threading
        lab.events, lab.event_id, lab.lock = collections.deque(), 0, threading.RLock()
        return lab

    def test_silent_broker(self):
        lab = self.lab()
        lab.diff({"down": {}, "brokers": ["broker-1"]},
                 {"down": {"broker-1": 1.0}, "brokers": ["broker-1"], "broker_errors": {"broker-1": "timed out"}})
        (msg,) = [e["msg"] for e in lab.events]
        self.assertNotIn("stay with it", msg)
        self.assertIn("not readable", msg)

    def test_unknown_after_unlocked_is_not_agreement(self):
        cases = ((False, {"state": "unknown", "owner": None, "lock_known": False}),
                 (False, {"state": "owned", "owner": "broker-1", "lock_known": False}),
                 (True, {"state": "owned", "owner": "broker-1", "lock_known": True, "claim_read_at": 1000.0,
                         "lock_read_at": 999.0}))
        for agree, cur in cases:
            lab = self.lab()
            lab.lock_events({"a": cur}, {"a": {"state": "unlocked"}})
            (msg,) = [e["msg"] for e in lab.events]
            self.assertEqual("agree again" in msg, agree, msg)

    def test_disagreement_is_dated_and_claims_no_serving(self):
        lab = self.lab()
        lab.lock_events({"a": {"state": "unlocked", "owner": None, "claimed_by": "broker-1", "lock_owner": None,
                               "lock_listed": False, "claim_read_at": 1000.5, "lock_read_at": 998.0,
                               "claim_lock_gap_s": 2.5, "lock_known": True}}, {"a": {"state": "owned"}})
        (msg,) = [e["msg"] for e in lab.events]
        self.assertIn("2.5s apart", msg)
        self.assertNotIn("serving without", msg)
        self.assertIn("not measured", msg)

    def test_admin_failure_frame_drops_the_lock_comparison(self):
        from unittest import mock
        mod = lab_module()
        lab = mod.Lab()
        lab.obs_prev = {"partitions": [{"n": 0, "state": "owned", "owner": "broker-1", "last_owner": "broker-1",
                                        "lock_known": True, "lock_owner": "broker-1", "claim_read_at": 5.0,
                                        "ledger": None, "ensemble_changes": None}],
                        "bundles": [], "bundle_states": {}}
        with mock.patch.object(lab, "snapshot_cluster", side_effect=ValueError("broker list is not a list of ids")):
            with self.assertRaises(mod.FailedRead):
                lab.observe_once(None)
            g = lab.sources["admin"].read_once()  # the source publishes the error frame with its error
        self.assertIn("broker list", g.err)
        p = lab.cluster["partitions"][0]
        self.assertEqual((p["state"], p["owner"], p["lock_known"], p["lock_owner"], p["claim_read_at"]),
                         ("unknown", None, None, None, None))
        self.assertIsNone(lab.where(0)["owner"])

    def test_broker_stats_nulls_are_errors(self):
        from pulsarlab.logic import broker_stats_consumers
        prefix = "persistent://lab/demo/orders-partition-"
        for bad in ({"lab/demo": None}, {"lab/demo": {"0x0_0x1": None}}, {"lab/demo": {"0x0_0x1": {"persistent": None}}}):
            with self.assertRaises(ValueError, msg=bad):
                broker_stats_consumers(bad, "lab/demo", prefix, "lab")
        self.assertEqual(broker_stats_consumers({"other/ns": {}}, "lab/demo", prefix, "lab"), {})  # nothing loaded

    def test_bundle_answer_that_is_not_a_bundle_is_an_error(self):
        from unittest import mock
        mod = lab_module()
        lab = mod.Lab()
        with mock.patch.object(lab, "get", return_value="<html>gateway</html>"):
            lab.refresh_bundles(1, {"0x0_0x1"})
        self.assertNotIn(0, lab.part_bundle)
        self.assertIn("not a bundle", lab.readings["part_bundle"]["error"])


class StrictInboundJsonTest(unittest.TestCase):
    def test_nan_in_a_request_body_is_refused(self):
        from pulsarlab import logic
        for raw in (b'{"rate": NaN}', b'{"rate": Infinity}'):
            with self.assertRaises(ValueError):
                logic.loads_strict(raw)
        self.assertEqual(logic.loads_strict(b'{"rate": 5}'), {"rate": 5})


class LastDumpTest(unittest.TestCase):
    """A failed dump read keeps the last dump, dated; its age, not the failure, decides freshness."""

    def test_failed_read_keeps_the_previous_dump(self):
        reg = {"read_at": 1000.0, "read_mono": 50.0, "bundles": [{"range": "a", "owner_id": "x"}],
               "error": "dump: TimeoutError: timed out"}
        locks, at = logic.last_dump(reg)
        self.assertEqual(locks, [{"range": "a", "owner_id": "x"}])
        self.assertEqual(at, {"at": 1000.0, "mono": 50.0})
        st = {"a": {"state": logic.OWNED, "owner": "b1"}}
        fresh = logic.lock_check(st, locks, at, {"b1": {"at": 1001.0, "mono": 51.0}}, {"b1": "x"}, 52.0, 6.0)
        self.assertTrue(fresh["a"]["lock_known"])
        old = logic.lock_check(st, locks, at, {"b1": {"at": 1001.0, "mono": 51.0}}, {"b1": "x"}, 57.0, 6.0)
        self.assertFalse(old["a"]["lock_known"])

    def test_never_read(self):
        self.assertEqual(logic.last_dump({"read_at": None, "bundles": None, "error": "no leader"}), (None, None))
        self.assertEqual(logic.last_dump(None), (None, None))
        self.assertEqual(logic.last_dump({"read_at": 1.0, "bundles": []}), (None, None))  # no monotonic time


class ZkDumpConnectionsTest(unittest.TestCase):
    """Observed live: ZooKeeper's dump states 9 connections and lists 8 (the connection printing
    the dump is counted, not listed). The locks in the ephemerals section are complete and must be
    kept; only "not connected" can no longer be concluded for an unlisted session."""

    DUMP = """SessionTracker dump:
Session Sets (2)/(2):
1 expire at Mon Dec 07 18:06:22 GMT 2026:
\t0x1
1 expire at Mon Dec 07 18:06:28 GMT 2026:
\t0x2
ephemeral nodes dump:
Sessions with Ephemerals (2):
0x1:
\t/loadbalance/brokers/b1:8080
0x2:
\t/namespace/lab/demo/0x00000000_0x10000000
Connections dump:
Connections Sets (1)/({n}):
1 expire at Mon Dec 07 18:06:30 GMT 2026:
\tip: /172.19.0.8:44906 sessionId: 0x1
"""

    def test_fewer_connections_listed_than_stated_keeps_the_locks(self):
        got = logic.parse_zk_dump(self.DUMP.format(n=2))
        self.assertEqual(got["0x2"]["paths"], ["/namespace/lab/demo/0x00000000_0x10000000"])
        self.assertIs(got["0x1"]["connected"], True)
        self.assertIsNone(got["0x2"]["connected"])  # unlisted: unknown, not disconnected

    def test_every_connection_listed_says_disconnected(self):
        got = logic.parse_zk_dump(self.DUMP.format(n=1))
        self.assertIs(got["0x2"]["connected"], False)

    def test_more_listed_than_stated_is_an_error(self):
        with self.assertRaises(logic.ZkReplyError):
            logic.parse_zk_dump(self.DUMP.format(n=0))
