"""Small synchronous client for the versioned VectorDB HTTP API."""
import json
import os
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


class VectorDBError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Client:
    def __init__(self, url="http://127.0.0.1:8080", token=None, timeout=10, ssl_context=None):
        self.url = url.rstrip("/")
        self.token = token if token is not None else os.environ.get("VECTORDB_API_TOKEN", "")
        self.timeout = timeout
        self.ssl_context = ssl_context

    def _request(self, method, path, body=None):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        request = Request(self.url + path, method=method, headers=headers,
                          data=json.dumps(body, allow_nan=False).encode() if body is not None else None)
        try:
            with urlopen(request, timeout=self.timeout, context=self.ssl_context) as response:
                return json.load(response)
        except HTTPError as error:
            try:
                message = json.load(error).get("error", str(error))
            except (ValueError, AttributeError):
                message = str(error)
            raise VectorDBError(error.code, message) from error

    def insert(self, vector):
        return self._request("POST", "/api/v1/vectors", vector)

    def batch_insert(self, vectors):
        return self._request("POST", "/api/v1/vectors/batch", {"vectors": vectors})

    def search(self, vector, top_k=10, namespace="", metadata_filter=None, omit_vector_data=False):
        return self._request("POST", "/api/v1/vectors/search", {
            "vector": vector, "top_k": top_k, "namespace": namespace,
            "metadata_filter": metadata_filter or {},
            "omit_vector_data": omit_vector_data,
        })["results"]

    def update(self, vector):
        return self._request("PUT", "/api/v1/vectors/" + quote(vector["id"], safe=""), vector)

    def delete(self, vector_id, namespace=""):
        return self._request("DELETE", "/api/v1/vectors/" + quote(vector_id, safe="") + "?" +
                             urlencode({"namespace": namespace}))

    def batch_delete(self, ids, namespace=""):
        return self._request("POST", "/api/v1/vectors/batch-delete", {"ids": ids, "namespace": namespace})

    def stats(self):
        return self._request("GET", "/api/v1/stats")
