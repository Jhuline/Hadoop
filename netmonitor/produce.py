"""Publish one RIPE Atlas census for the selected countries to Kafka."""
import json
import subprocess
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

COUNTRIES = ("CL", "AR", "BR", "CO", "PE")
API = "https://atlas.ripe.net/api/v2/probes/"


def collect(country, captured_at):
    url = API + "?" + urllib.parse.urlencode({"country_code": country})
    seen = {}
    while url:
        with urllib.request.urlopen(url, timeout=30) as response:
            page = json.load(response)
        for probe in page["results"]:
            status = probe["status"]["id"]
            if probe["is_public"] and status in (1, 2):
                tags = {tag["slug"] for tag in probe["tags"]}
                ipv6 = None
                if "system-ipv6-works" in tags:
                    ipv6 = True
                elif "system-ipv6-doesnt-work" in tags:
                    ipv6 = False
                seen[probe["id"]] = {
                    "probe_id": probe["id"], "country": country,
                    "connected": status == 1, "ipv6_works": ipv6,
                    "captured_at_utc": captured_at,
                }
        url = page["next"]
    if not seen:
        raise RuntimeError("No eligible probes for " + country)
    return list(seen.values())


if __name__ == "__main__":
    topic = sys.argv[1]
    captured_at = datetime.now(timezone.utc).isoformat()
    events = [event for country in COUNTRIES for event in collect(country, captured_at)]
    subprocess.run(
        ["sudo", "docker", "exec", "kafka", "kafka-topics", "--bootstrap-server",
         "kafka:9092", "--create", "--topic", topic, "--partitions", "1",
         "--replication-factor", "1"],
        check=True,
    )
    subprocess.run(
        ["sudo", "docker", "exec", "-i", "kafka", "kafka-console-producer",
         "--bootstrap-server", "kafka:9092", "--topic", topic,
         "--command-property", "acks=all"],
        input="".join(json.dumps(event) + "\n" for event in events),
        text=True, check=True,
    )
    print("Published {} events to {}".format(len(events), topic))
