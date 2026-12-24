"""NormaDB client.

>>> db = Client("https://norma.example", key="...")
>>> ns = db.namespace("acme")
>>> ns.put([entity("Person", "ann", properties={"name": "Ann Li"}, acl="staff")])
>>> person = db.as_caller(user="ann", groups=["staff"]).namespace("acme")
>>> person.search(text="who is Ann", min_seq=ns.last_seq)

Helpers live in ``normadb.files``, ``normadb.models``, ``normadb.embed``,
``normadb.extract`` and ``normadb.review``."""

from ._http import RetryPolicy
from .client import Client, ImportReport, Namespace
from .errors import (
    ConversionError,
    ImportFailed,
    ModelError,
    NormaError,
    RequestFailed,
    ReviewError,
    RuleViolation,
)
from .records import (
    Record,
    decode_vector,
    encode_vector,
    entity,
    id_of,
    new_request_id,
    passage,
    record_id,
    relation,
    relation_id,
)

__version__ = "0.1.0"

__all__ = [
    "Client", "ConversionError", "ImportFailed", "ImportReport", "ModelError", "Namespace",
    "NormaError", "Record", "RequestFailed", "RetryPolicy", "ReviewError", "RuleViolation",
    "decode_vector", "encode_vector", "entity", "id_of", "new_request_id", "passage",
    "record_id", "relation", "relation_id",
]
