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
assert client.check_client_status("sdk-unknown-client").status == "not_found"
assert client.check_client_status("sdk-banned-client").status == "banned"
ack = client.emit("sdk.integration", {"language": "python"})
assert ack.queued and ack.event_id
receipts = client.flush()
assert len(receipts) == 1 and receipts[0].id > 0 and receipts[0].event_id == ack.event_id
assert client.check_client_status().status == "allowed"
client.close()
try:
    Client(**options, secret="wrong-project-secret-only").emit(
        "sdk.integration", {}, send_immediately=True
    )
except APIError as error:
    assert error.status == 401
else:
    raise AssertionError("Wrong secret must return 401.")
print("PASS Python real-server HTTPS integration")
