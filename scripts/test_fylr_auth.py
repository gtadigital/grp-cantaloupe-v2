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
        resp = fake_response(200, {"count": 3, "objects": []})
        with mock.patch.object(easydb.requests, "post", return_value=resp) as post:
            result = easydb.check_for_updates(s, "person", "1970-01-01T00:00:00Z")
        self.assertTrue(result)
        self.assertEqual(post.call_args.kwargs["headers"], {"Authorization": "Bearer tok123"})
        self.assertEqual(post.call_args.kwargs["json"]["languages"], ["de-DE"])

    def test_check_for_updates_filters_on_last_modified_without_sorting(self):
        s = self.make_session()
        s.token = "tok123"
        with mock.patch.object(easydb.requests, "post", return_value=fake_response(200, {"count": 1})) as post:
            self.assertTrue(easydb.check_for_updates(s, "digital_object", "2026-01-14 13:44:17.000"))
        payload = post.call_args.kwargs["json"]
        self.assertNotIn("sort", payload)
        self.assertEqual(payload["search"], [{"type": "range", "field": "_last_modified",
                                              "from": "2026-01-14T13:44:17Z"}])

    def test_check_for_updates_false_when_nothing_modified(self):
        s = self.make_session()
        s.token = "tok123"
        with mock.patch.object(easydb.requests, "post", return_value=fake_response(200, {"count": 0})):
            self.assertFalse(easydb.check_for_updates(s, "digital_object", "2026-01-14 13:44:17.000"))

    def test_to_fylr_timestamp(self):
        self.assertEqual(easydb.to_fylr_timestamp("2026-01-14 13:44:17.000"), "2026-01-14T13:44:17Z")
        self.assertEqual(easydb.to_fylr_timestamp("2026-01-14T13:44:17Z"), "2026-01-14T13:44:17Z")
        for bad in (None, "", "not a date"):
            self.assertEqual(easydb.to_fylr_timestamp(bad), "1970-01-01T00:00:00Z")

    def test_export_calls_use_bearer_header_not_token_param(self):
        s = self.make_session()
        s.token = "tok123"
        exp = mock.Mock(id=7)
        with mock.patch.object(easydb.requests, "post", return_value=fake_response(200, {})) as post:
            easydb.start_export(s, exp)
        self.assertEqual(post.call_args.kwargs["headers"], {"Authorization": "Bearer tok123"})
        self.assertNotIn("params", post.call_args.kwargs)


    def test_download_export_uses_documented_zip_route(self):
        import io, zipfile
        s = self.make_session()
        s.token = "tok123"
        buf = io.BytesIO()
        zipfile.ZipFile(buf, "w").close()
        resp = fake_response(200)
        resp.content = buf.getvalue()
        with mock.patch.object(easydb.requests, "get", return_value=resp) as get:
            easydb.download_export(s, mock.Mock(id=7, objecttypes=["x"]), "/tmp", mock.Mock(), "item-")
        self.assertEqual(get.call_args.args[0], BASE + "/api/v1/export/7/zip/")

    def test_pipeline_stores_start_time_taken_before_the_export_is_created(self):
        from datetime import datetime
        import pytz
        created_at = []
        export = mock.Mock(id=7)

        def fake_create(*args, **kwargs):
            created_at.append(datetime.now(pytz.utc))
            return export, {}

        with mock.patch.object(easydb, "check_purge_export"), \
             mock.patch.object(easydb, "create_export", side_effect=fake_create), \
             mock.patch.object(easydb, "start_export", return_value=(export, {})), \
             mock.patch.object(easydb, "check_export_status", return_value={"_state": "done"}), \
             mock.patch.object(easydb, "download_export") as download, \
             mock.patch.object(easydb, "delete_export"):
            easydb.run_export_pipeline(self.make_session(), "digital_object", "/tmp", mock.Mock(), "item-")
        self.assertLessEqual(download.call_args.kwargs["last_updated"], created_at[0])

    def test_digital_object_export_requests_file_versions_without_binaries(self):
        d = easydb.getExportDict(easydb.Export("digital_object", False), False)
        field = d["export"]["eas_fields"]["do_grpm_06.do_digitalobject"]
        self.assertFalse(field["files"])
        self.assertTrue(field["include_non_preferred"])
        self.assertIn({"type": "original", "format": "long"}, field["data"])
        self.assertIn({"type": "version", "version": "office.preview", "format": "long"}, field["data"])
        self.assertEqual(easydb.getExportDict(easydb.Export("person", False), False)["export"]["eas_fields"], {})

    def test_extractor_reads_the_deep_links_fylr_lists(self):
        import tempfile, os
        import extract_xml_to_csv as ex

        def version(name, url):
            return f'<version name="{name}"><deep_link_url>{url}</deep_link_url></version>'

        def item(files):
            return ("<objects><do_grpm_06><_system_object_id>1</_system_object_id><do_digitalobject><files>"
                    + files + "</files></do_digitalobject></do_grpm_06></objects>")

        image = ('<file><class>image</class><extension>jpg</extension><versions>'
                 + version("original", "https://x/img") + "</versions></file>")
        pdf = ('<file><class>office</class><extension>pdf</extension><versions>'
               + version("original", "https://x/pdf") + version("preview", "https://x/pdf/preview") + "</versions></file>")
        no_versions = "<file><class>image</class><extension>jpg</extension><versions></versions></file>"
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "item-1.xml")

            def extract(xml):
                open(path, "w").write(item(xml))
                return ex.extract_data_from_xml(path)

            self.assertEqual(extract(image), ("1", "item-1.xml", "https://x/img", None))
            # with a pdf the image is the preview of the pdf
            self.assertEqual(extract(pdf), ("1", "item-1.xml", "https://x/pdf/preview", "https://x/pdf"))
            self.assertIsNone(extract(image.replace("jpg", "nef")))
            self.assertIsNone(extract(no_versions))

    def test_pipeline_treats_done_with_warnings_as_finished(self):
        export = mock.Mock(id=7)
        with mock.patch.object(easydb, "check_purge_export"), \
             mock.patch.object(easydb, "create_export", return_value=(export, {})), \
             mock.patch.object(easydb, "start_export", return_value=(export, {})), \
             mock.patch.object(easydb, "check_export_status", return_value={"_state": "done_with_warnings"}), \
             mock.patch.object(easydb, "download_export") as download, \
             mock.patch.object(easydb, "delete_export"):
            easydb.run_export_pipeline(self.make_session(), "digital_object", "/tmp", mock.Mock(), "item-")
        download.assert_called_once()


if __name__ == "__main__":
    unittest.main()
