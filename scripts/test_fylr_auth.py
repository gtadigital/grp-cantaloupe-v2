"""
Mock tests for the fylr OAuth2 login in utils/easydb.py (no network needed).
Run from this folder: python -m unittest test_fylr_auth -v
"""
import logging
import sys
import types
import unittest
from unittest import mock

for name in ("pytz", "tqdm"):
    try:
        __import__(name)
    except ImportError:
        mod = types.ModuleType(name)
        if name == "tqdm":
            mod.tqdm = lambda it, **kw: it
        sys.modules[name] = mod
try:
    import utils.logger_helper  # noqa: F401
except ImportError:
    lh = types.ModuleType("utils.logger_helper")
    lh.setup_logger = lambda: logging.getLogger("test")
    sys.modules["utils.logger_helper"] = lh

from utils import easydb  # noqa: E402

BASE = "https://fylr.example"


def fake_response(status=200, payload=None):
    r = mock.Mock()
    r.status_code = status
    r.json.return_value = payload if payload is not None else {}
    r.text = str(payload)
    return r


class FylrAuthTests(unittest.TestCase):
    def make_session(self):
        s = easydb.Session(BASE, client_id="my-client")
        s._setLogin("user@example.com")
        s._setPassword("secret")
        return s

    def test_urls_use_oauth2_not_easydb_session(self):
        s = self.make_session()
        self.assertEqual(s.token_url, BASE + "/api/oauth2/token")
        self.assertEqual(s.revoke_url, BASE + "/api/oauth2/revoke")
        self.assertFalse(hasattr(s, "new_session"))

    def test_authenticate_uses_password_grant_and_stores_token(self):
        s = self.make_session()
        with mock.patch.object(easydb.requests, "post",
                               return_value=fake_response(200, {"access_token": "tok123"})) as post:
            easydb.authenticate_session(s)
        args, kwargs = post.call_args
        self.assertEqual(args[0], BASE + "/api/oauth2/token")
        self.assertEqual(kwargs["data"], {
            "grant_type": "password", "client_id": "my-client",
            "username": "user@example.com", "password": "secret"})
        self.assertEqual(s.token, "tok123")
        self.assertEqual(easydb.auth_headers(s), {"Authorization": "Bearer tok123"})

    def test_client_secret_only_sent_when_configured(self):
        s = easydb.Session(BASE, client_id="c", client_secret="s3")
        s._setLogin("u"); s._setPassword("p")
        with mock.patch.object(easydb.requests, "post",
                               return_value=fake_response(200, {"access_token": "t"})) as post:
            easydb.authenticate_session(s)
        self.assertEqual(post.call_args.kwargs["data"]["client_secret"], "s3")

    def test_deauthenticate_revokes_token(self):
        s = self.make_session()
        s.token = "tok123"
        with mock.patch.object(easydb.requests, "post", return_value=fake_response(200)) as post:
            easydb.deauthenticate_session(s)
        args, kwargs = post.call_args
        self.assertEqual(args[0], BASE + "/api/oauth2/revoke")
        self.assertEqual(kwargs["data"]["token"], "tok123")
        self.assertEqual(s.token, "")

    def test_password_and_token_not_logged(self):
        s = self.make_session()
        with mock.patch.object(easydb.requests, "post",
                               return_value=fake_response(200, {"access_token": "tok123"})), \
             self.assertLogs(easydb.logger.name, level="INFO") as cm:
            easydb.authenticate_session(s)
        joined = " ".join(cm.output)
        self.assertNotIn("secret", joined)
        self.assertNotIn("tok123", joined)

    def test_check_for_updates_sends_bearer_header(self):
        s = self.make_session()
        s.token = "tok123"
        resp = fake_response(200, {"objects": [{"_last_modified": "2026-01-01T00:00:00Z"}]})
        with mock.patch.object(easydb.requests, "post", return_value=resp) as post:
            result = easydb.check_for_updates(s, "person", "1970-01-01T00:00:00Z")
        self.assertTrue(result)
        self.assertEqual(post.call_args.kwargs["headers"], {"Authorization": "Bearer tok123"})
        self.assertEqual(post.call_args.kwargs["json"]["languages"], ["de-DE"])

    def test_export_calls_use_bearer_header_not_token_param(self):
        s = self.make_session()
        s.token = "tok123"
        exp = mock.Mock(id=7)
        with mock.patch.object(easydb.requests, "post", return_value=fake_response(200, {})) as post:
            easydb.start_export(s, exp)
        self.assertEqual(post.call_args.kwargs["headers"], {"Authorization": "Bearer tok123"})
        self.assertNotIn("params", post.call_args.kwargs)


if __name__ == "__main__":
    unittest.main()
