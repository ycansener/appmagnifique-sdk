import os
import ssl

from appmagnifique_sdk import APIError, Client

options = dict(
    base_url=os.environ["APPMAGNIFIQUE_BASE_URL"],
    client_id=" test-client ",
    client_public_key=" PUBLIC\nKEY ",
    distro_id=" test-distro ",
    ssl_context=ssl.create_default_context(cafile=os.environ["APPMAGNIFIQUE_CA_FILE"]),
)
client = Client(**options, secret="test-project-secret-only")
assert client.emit("sdk.integration", {"language": "python"}).id > 0
try:
    Client(**options, secret="wrong-project-secret-only").emit("sdk.integration", {})
except APIError as error:
    assert error.status == 401
else:
    raise AssertionError("Wrong secret must return 401.")
print("PASS Python real-server HTTPS integration")
