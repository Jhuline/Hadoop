"""Update Google Sheets with the indicators from one completed Spark run."""
import argparse
import json
import os
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

FIELDS = (
    "captured_at_utc",
    "country",
    "probes",
    "connected_probes",
    "ipv6_evaluated",
    "ipv6_working",
    "connected_pct",
)


def load_rows(folder):
    parts = sorted(folder.glob("part-*.json"))
    if not (folder / "_SUCCESS").is_file() or not parts:
        raise ValueError("Spark no dejó un resultado completo en esa carpeta.")
    records = [
        json.loads(line)
        for part in parts
        for line in part.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    return [
        [record[field] for field in FIELDS] + [record.get("ipv6_working_pct", "")]
        for record in sorted(records, key=lambda record: record["country"])
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_folder", type=Path)
    args = parser.parse_args()
    url = os.environ.get("NETMONITOR_SHEETS_URL", "")
    token = os.environ.get("NETMONITOR_TOKEN")
    endpoint = urlparse(url)
    if (endpoint.scheme != "https" or endpoint.netloc != "script.google.com"
            or not endpoint.path.endswith("/exec") or not token):
        parser.error("Configura NETMONITOR_SHEETS_URL y NETMONITOR_TOKEN.")

    try:
        rows = load_rows(args.result_folder)
        payload = json.dumps({"token": token, "rows": rows}).encode("utf-8")
        request = Request(
            url, data=payload, headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=45) as response:
            result = json.load(response)
    except (KeyError, OSError, ValueError, URLError) as error:
        parser.exit(1, "No se pudo actualizar Sheets: {}\n".format(type(error).__name__))
    if result.get("ok") is not True or result.get("rows") != len(rows):
        parser.exit(1, "Sheets no confirmó la actualización: {}\n".format(
            result.get("error", "respuesta inesperada"),
        ))
    print("Sheets actualizado: {} países, consulta {}.".format(
        len(rows), result["captured_at_utc"],
    ))


if __name__ == "__main__":
    main()
