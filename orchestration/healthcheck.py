"""Exit 0 if the Dagster web server has loaded the code location, 1 if not.

scripts/dagster_supervisor.sh runs this inside the dagster container. When the code server
dies, the web server keeps answering but reports the location as an error, so this asks the
web server rather than checking that a process exists. Standard library only, so it starts fast.
"""

import json
import sys
import urllib.request

URL = "http://localhost:3000/graphql"
TIMEOUT_SECONDS = 10
QUERY = (
    "{ workspaceOrError { ... on Workspace { locationEntries {"
    " name locationOrLoadError { __typename } } } } }"
)


def code_locations_loaded(body):
    """True if every code location loaded. A load error or a location still loading is False."""
    workspace = (body.get("data") or {}).get("workspaceOrError") or {}
    entries = workspace.get("locationEntries")
    loaded = [(entry.get("locationOrLoadError") or {}).get("__typename") == "RepositoryLocation"
              for entry in entries or []]
    return bool(loaded) and all(loaded)


def main(url=URL, timeout=TIMEOUT_SECONDS):
    request = urllib.request.Request(
        url, data=json.dumps({"query": QUERY}).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = json.load(response)
    except (OSError, ValueError) as error:  # refused, timed out, or not JSON
        print(f"healthcheck: no answer from the Dagster web server: {error}", file=sys.stderr)
        return 1
    if code_locations_loaded(body):
        return 0
    print("healthcheck: the Dagster code location is not loaded", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
