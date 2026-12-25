# SPDX-License-Identifier: Apache-2.0
"""Haystack's own document store test suite (`haystack.testing.document_store`, haystack-ai 3.6.0:
write, count, delete, filter, delete all, delete and update by filter, count and metadata queries)
and its async counterparts, against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY).
The expectations are the suite's; none is written from what the store printed."""

import os
import uuid
from collections.abc import Generator

import pytest
from haystack import Document
from haystack.document_stores.errors import DuplicateDocumentError
from haystack.testing.document_store import (
    CountDocumentsByFilterTest,
    CountUniqueMetadataByFilterTest,
    DocumentStoreBaseExtendedTests,
    GetMetadataFieldMinMaxTest,
    GetMetadataFieldsInfoTest,
    GetMetadataFieldUniqueValuesTest,
)
from haystack.testing.document_store_async import (
    CountDocumentsAsyncTest,
    CountDocumentsByFilterAsyncTest,
    CountUniqueMetadataByFilterAsyncTest,
    DeleteAllAsyncTest,
    DeleteByFilterAsyncTest,
    DeleteDocumentsAsyncTest,
    FilterDocumentsAsyncTest,
    GetMetadataFieldMinMaxAsyncTest,
    GetMetadataFieldsInfoAsyncTest,
    GetMetadataFieldUniqueValuesAsyncTest,
    UpdateByFilterAsyncTest,
    WriteDocumentsAsyncTest,
)
from oliviadb import OliviaDbClient
from oliviadb_haystack import OliviaDBDocumentStore

URL = os.environ.get("OLIVIADB_SERVER_URL")
pytestmark = pytest.mark.skipif(not URL, reason="OLIVIADB_SERVER_URL not set")


def make_store(**kw: object) -> OliviaDBDocumentStore:
    assert URL
    c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
    return OliviaDBDocumentStore(client=c, root=("hs-tests", uuid.uuid4().hex), **kw)  # type: ignore[arg-type]


class TestSync(
    DocumentStoreBaseExtendedTests,
    CountDocumentsByFilterTest,
    CountUniqueMetadataByFilterTest,
    GetMetadataFieldsInfoTest,
    GetMetadataFieldMinMaxTest,
    GetMetadataFieldUniqueValuesTest,
):
    @pytest.fixture
    def document_store(self) -> Generator[OliviaDBDocumentStore, None, None]:
        s = make_store()
        yield s
        s.delete_all_documents()

    def test_write_documents(self, document_store: OliviaDBDocumentStore) -> None:
        # The suite leaves the default policy to the store ("override this test"): this store's is FAIL,
        # as InMemoryDocumentStore's is.
        doc = Document(content="test doc")
        assert document_store.write_documents([doc]) == 1
        with pytest.raises(DuplicateDocumentError):
            document_store.write_documents([doc])
        assert document_store.filter_documents() == [doc]


class TestAsync(
    CountDocumentsAsyncTest,
    CountDocumentsByFilterAsyncTest,
    CountUniqueMetadataByFilterAsyncTest,
    DeleteAllAsyncTest,
    DeleteByFilterAsyncTest,
    DeleteDocumentsAsyncTest,
    FilterDocumentsAsyncTest,
    GetMetadataFieldMinMaxAsyncTest,
    GetMetadataFieldsInfoAsyncTest,
    GetMetadataFieldUniqueValuesAsyncTest,
    UpdateByFilterAsyncTest,
    WriteDocumentsAsyncTest,
):
    @pytest.fixture
    def document_store(self) -> Generator[OliviaDBDocumentStore, None, None]:
        s = make_store()
        yield s
        s.delete_all_documents()

    async def test_write_documents_async(self, document_store: OliviaDBDocumentStore) -> None:
        doc = Document(content="test doc")
        assert await document_store.write_documents_async([doc]) == 1
        with pytest.raises(DuplicateDocumentError):
            await document_store.write_documents_async([doc])
        assert await document_store.filter_documents_async() == [doc]
