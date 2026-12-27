# AppMagnifique Python SDK

Python 3.11+, no runtime dependencies. From this folder:

```sh
python -m pip install .
```

```python
import os
from appmagnifique_sdk import APIError, Client, TransportError

client = Client(
    base_url=os.environ["APPMAGNIFIQUE_BASE_URL"],
    secret=os.environ["APPMAGNIFIQUE_SECRET"],
    client_id="my-service",
    client_public_key=os.environ["APPMAGNIFIQUE_CLIENT_PUBLIC_KEY"],
    distro_id=os.environ["APPMAGNIFIQUE_DISTRO_ID"],
)
try:
    receipt = client.emit("request.completed", {"duration_ms": 42, "status": 200})
    print(receipt.id, receipt.received_at)
except APIError as error:
    print("Ingestion rejected:", error.status)
except TransportError:
    print("Outcome unknown; do not blindly retry.")
```

`emit(..., timestamp=aware_datetime)` overrides the current UTC timestamp.
`timeout=10` configures seconds. A private CA can use
`ssl_context=ssl.create_default_context(cafile="ca.pem")`; verification remains
required. Requests never redirect or automatically retry.

No project ID or name is needed: the secret selects the project. Supplying the
optional `project=` keyword retains the legacy project-specific endpoint.
`distro_id` is required, is trimmed, and must contain 1-256 characters.

Development/build:

```sh
python -m pip install -e . build ruff
python -m unittest discover -s tests
ruff check .
ruff format --check .
python -m build
```

The wheel/source archive are written to `dist/`. The package is not yet published
to PyPI. See the repository README for shared limits and integration tests.
