import os

os.environ.setdefault('API_KEY', 'test-api-key')

import pytest
from fastapi.testclient import TestClient

from app.main import app


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)
