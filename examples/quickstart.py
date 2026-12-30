"""Quickstart: list companies from a connected Codat account.

Run with DESKLINE_API_KEY set and an end user ID:
    python examples/quickstart.py cons_...
"""

import sys

from deskline_codat import DesklineCodatClient


def main() -> None:
    client = DesklineCodatClient()
    api = client.for_consumer(sys.argv[1])
    for record in api.iterate_companies(limit=50):
        print(record["id"])


if __name__ == "__main__":
    main()
