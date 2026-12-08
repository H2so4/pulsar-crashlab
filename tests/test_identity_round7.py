"""Live round-7 finding: bookies advertise their compose hostname (bookie-N:3181), so the identity
rule must accept the bare service name, still binding its forward-resolved IP to the inspected container."""
import unittest

from pulsarlab import logic


def box(name, ip, status="running"):
    return {"name": name, "status": status, "ips": [ip], "id": "abc123", "inspect_age_s": 1.0}


class BareServiceNameTest(unittest.TestCase):
    def test_bare_bookie_name_binds_to_its_container(self):
        got = logic.docker_identity("bookie-1", "172.19.0.5", [box("pulsar-crashlab-bookie-1", "172.19.0.5")], 1.0, 30, "bookie")
        self.assertTrue(got["resolved"], got)
        self.assertEqual(got["container"], "pulsar-crashlab-bookie-1")

    def test_bare_name_still_needs_the_container_ip(self):
        got = logic.docker_identity("bookie-1", "172.19.0.9", [box("pulsar-crashlab-bookie-1", "172.19.0.5")], 1.0, 30, "bookie")
        self.assertFalse(got["resolved"])
        self.assertIn("not one of", got["why"])

    def test_other_names_are_refused(self):
        for dns in ("bookie", "zk1", "other-bookie-1", "broker-1"):
            got = logic.docker_identity(dns, "172.19.0.5", [box("pulsar-crashlab-bookie-1", "172.19.0.5")], 1.0, 30, "bookie")
            self.assertFalse(got["resolved"], dns)


if __name__ == "__main__":
    unittest.main()
