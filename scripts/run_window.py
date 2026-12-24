"""Ask the running pipeline to load one date or backfill a range.

  py scripts/run_window.py 2021-10-31
  py scripts/run_window.py 2021-10-01 2021-10-31

The pipeline answers as soon as it accepts the request. Check etl.run_log for the result.
"""

import argparse
import datetime
import json
import urllib.request

from nifi_client import load_settings


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("start", type=datetime.date.fromisoformat)
    parser.add_argument("end", type=datetime.date.fromisoformat, nargs="?")
    args = parser.parse_args()
    end = args.end or args.start
    if end < args.start:
        parser.error("end is before start")

    port = load_settings().get("TRIGGER_PORT") or "8081"
    body = json.dumps({"start_date": args.start.isoformat(), "end_date": end.isoformat()}).encode()
    request = urllib.request.Request(f"http://127.0.0.1:{port}/runs", data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        print(f"Requested {args.start} to {end}: HTTP {response.status}")


if __name__ == "__main__":
    main()
