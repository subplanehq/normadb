import fake
import pytest

from normadb import Client, RetryPolicy

FAST = RetryPolicy(attempts=5, first_wait=0.001, max_wait=0.002, total=5)


@pytest.fixture
def server():
    s = fake.serve()
    yield s
    s.shutdown()
    s.server_close()


@pytest.fixture
def engine(server):
    return server.engine


@pytest.fixture
def db(server):
    with Client(f"http://127.0.0.1:{server.server_address[1]}", key="secret", retry=FAST) as c:
        yield c


@pytest.fixture
def ns(db):
    return db.namespace("acme")
