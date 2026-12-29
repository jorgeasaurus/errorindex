#!/usr/bin/env python3
"""Offline checks for Learn HTML fallback parsing."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import scrape_errors


# Learn renders the title and the article as two separate div.content nodes.
# 0x00cf0005 lives in the second one.
_LEARN_FIXTURE = """
<div class="content"><h1>Software update agent error codes</h1></div>
<div class="content">
<table>
<thead>
<tr><th>Error code</th><th>Symbolic name</th><th>More information</th></tr>
</thead>
<tbody>
<tr>
<td><strong><code>0x00cf0005</code></strong></td>
<td><code>OM_S_REBOOT_REQUIRED</code></td>
<td>The system must be restarted to complete the update installation.</td>
</tr>
</tbody>
</table>
</div>
"""


class LearnHtmlFallbackTest(unittest.TestCase):
    def test_renamed_agent_page_keeps_symbolic_message(self):
        markdown = scrape_errors.html_content_to_markdown(_LEARN_FIXTURE)
        self.assertIn("0x00cf0005", markdown)
        self.assertIn("OM_S_REBOOT_REQUIRED", markdown)

        with tempfile.TemporaryDirectory() as tmp:
            page = Path(tmp) / "intune/device-updates/windows/ref-agent-error-codes.md"
            page.parent.mkdir(parents=True)
            page.write_text(markdown, encoding="utf-8")
            errors = scrape_errors.parse_intune(Path(tmp))

        match = [e for e in errors if e["code"].lower() == "0x00cf0005"]
        self.assertEqual(len(match), 1)
        self.assertEqual(
            match[0]["message"],
            "OM_S_REBOOT_REQUIRED \u2014 The system must be restarted to complete the update installation.",
        )
        self.assertEqual(match[0]["description"], "")

    def test_scrape_keeps_previous_on_empty_or_sharp_drop(self):
        keep = scrape_errors.scrape_should_keep_previous
        self.assertTrue(keep(0, 516))
        self.assertTrue(keep(257, 516))  # more than 50% below
        self.assertFalse(keep(258, 516))  # exactly half remains
        self.assertFalse(keep(400, 516))
        self.assertFalse(keep(0, None))
        self.assertFalse(keep(0, 0))
        self.assertFalse(keep(10, 10))
        self.assertEqual(
            scrape_errors.previous_committed_count({"count": 516, "errors": {"a": {}, "b": {}}}),
            516,
        )

    def test_patient_backoff_outlasts_the_short_retry(self):
        self.assertEqual(scrape_errors.fetch_backoff_seconds(0, patient=False), 2)
        self.assertEqual(scrape_errors.fetch_backoff_seconds(2, patient=False), 6)
        self.assertGreaterEqual(scrape_errors.fetch_backoff_seconds(0, patient=True), 8)
        self.assertGreater(
            scrape_errors.fetch_backoff_seconds(2, patient=True),
            scrape_errors.fetch_backoff_seconds(2, patient=False),
        )

    def test_kept_product_reuses_committed_manifest_rows(self):
        manifest = {
            "d": [
                {"c": "0x1", "p": "Windows Update", "t": "General", "m": "one", "h": False},
                {"c": "0x1", "p": "Windows Update", "t": "Other", "m": "two", "h": False},
                {"c": "AADSTS1", "p": "Entra ID", "t": "Authentication", "m": "aad", "h": False},
            ]
        }
        rows = scrape_errors.manifest_rows_for_product(manifest, "Windows Update")
        self.assertEqual(len(rows), 2)
        self.assertTrue(scrape_errors.scrape_should_keep_previous(0, len(rows)))

    def test_non_json_body_is_not_pinned_in_the_fetch_cache(self):
        url = "https://learn.microsoft.com/en-us/intune/configmgr/core/toc.json"
        scrape_errors._FETCH_BODY_CACHE[url] = "<html>not json</html>"
        try:
            self.assertIsNone(scrape_errors._fetch_json(url))
            self.assertNotIn(url, scrape_errors._FETCH_BODY_CACHE)
        finally:
            scrape_errors._FETCH_BODY_CACHE.pop(url, None)

    def test_fetch_retries_keep_the_accepted_user_agent(self):
        agents = [scrape_errors._fetch_headers(attempt)["User-Agent"] for attempt in range(4)]
        self.assertEqual(len(set(agents)), 1)
        self.assertNotIn("ErrorIndex-Scraper", agents[0])

    def test_collapse_keeps_richer_text_for_shared_code(self):
        collapsed = scrape_errors.collapse_by_code([
            {
                "code": "0x80cf0440",
                "category": "General",
                "message": "OM_E_PT_ENDPOINT_DISCONNECTED \u2014 The connection to the service endpoint terminated.",
                "description": "",
                "resolution": "",
            },
            {
                "code": "0x80cf0440",
                "category": "Enrollment",
                "message": "",
                "description": "",
                "resolution": "Trial or paid account is suspended.",
            },
        ])
        self.assertEqual(len(collapsed), 1)
        self.assertIn("OM_E_PT_ENDPOINT_DISCONNECTED", collapsed[0]["message"])


class ExchangeScrapingTest(unittest.TestCase):
    def test_exchange_sources_do_not_scrape_support_azure(self):
        exchange_sources = [s for s in scrape_errors.SOURCES if s["product"] == "Exchange"]
        self.assertTrue(exchange_sources)
        for src in exchange_sources:
            for sp in src.get("sparse_paths", []):
                self.assertFalse(sp.lower().startswith("support/azure"), f"Unexpected Azure path: {sp}")

    def test_classify_exchange_column_checks_text_before_code(self):
        self.assertEqual(scrape_errors.classify_exchange_column("Error description"), "message")
        self.assertEqual(scrape_errors.classify_exchange_column("Status message"), "message")
        self.assertEqual(scrape_errors.classify_exchange_column("Possible cause"), "message")
        self.assertEqual(scrape_errors.classify_exchange_column("Error code"), "code")
        self.assertEqual(scrape_errors.classify_exchange_column("Enhanced status code"), "code")
        self.assertEqual(scrape_errors.classify_exchange_column("Recommended action"), "resolution")

    def test_parse_exchange_excludes_azure_docs_and_keeps_ndr_docs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Azure doc mentioning "exchange" and "transport" should be excluded
            azure_doc = root / "support/azure/aks/troubleshoot-aks.md"
            azure_doc.parent.mkdir(parents=True)
            azure_doc.write_text(
                "# AKS troubleshooting\n\n"
                "Transport layer certificate exchange failed.\n\n"
                "| Error code | Error description |\n"
                "| --- | --- |\n"
                "| AKSCapacityError | Regional capacity constraints. |\n",
                encoding="utf-8",
            )

            # Genuine Exchange NDR doc with "Error description" before "Error code"
            exchange_doc = root / "support/exchange-online/ndr-errors.md"
            exchange_doc.parent.mkdir(parents=True)
            exchange_doc.write_text(
                "# Exchange Online NDR error codes\n\n"
                "| Error description | Error code | Resolution |\n"
                "| --- | --- | --- |\n"
                "| Bad destination mailbox address | 5.1.1 | Verify the recipient address. |\n"
                "| Routing loop detected | 5.4.6 or 5.4.14 | Check mail forwarding rules. |\n"
                "| Sender was not authenticated for public folder | 5.7.13 or 135 | Allow external senders. |\n",
                encoding="utf-8",
            )

            errors = scrape_errors.parse_exchange(root)

        codes = {e["code"]: e for e in errors}
        self.assertNotIn("AKSCapacityError", codes)
        self.assertIn("5.1.1", codes)
        self.assertEqual(codes["5.1.1"]["message"], "Bad destination mailbox address")
        self.assertEqual(codes["5.1.1"]["resolution"], "Verify the recipient address.")
        self.assertIn("5.4.6", codes)
        self.assertIn("5.4.14", codes)
        self.assertIn("5.7.13", codes)
        self.assertIn("5.7.135", codes)

    def test_parse_exchange_from_learn_html(self):
        html_fixture = """
        <div class="content">
        <table>
        <thead>
        <tr><th>Error code</th><th>Description</th><th>Possible cause</th></tr>
        </thead>
        <tbody>
        <tr><td>550 5.1.20</td><td>Multiple From addresses are not allowed</td><td>No Sender header present.</td></tr>
        <tr><td>4.7.500-699</td><td>Access denied, please try again later</td><td>Suspicious activity detected.</td></tr>
        </tbody>
        </table>
        </div>
        """
        url = "https://learn.microsoft.com/en-us/troubleshoot/exchange/email-delivery/ndr/non-delivery-reports-in-exchange-online"
        original_fetch = scrape_errors.fetch_url_text
        scrape_errors.fetch_url_text = lambda *_args, **_kwargs: html_fixture
        try:
            errors = scrape_errors.parse_exchange(url)
        finally:
            scrape_errors.fetch_url_text = original_fetch

        codes = {e["code"]: e for e in errors}
        self.assertIn("550 5.1.20", codes)
        self.assertEqual(codes["550 5.1.20"]["source_file"], url)
        self.assertEqual(codes["550 5.1.20"]["description"], "No Sender header present.")
        self.assertIn("4.7.500-699", codes)


class WorkdirSafetyTest(unittest.TestCase):
    def test_user_supplied_workdir_is_preserved(self):
        with tempfile.TemporaryDirectory() as user_tmp:
            user_dir = Path(user_tmp)
            keep_file = user_dir / "notes.txt"
            keep_file.write_text("do not delete", encoding="utf-8")
            keep_subdir = user_dir / "intune"
            keep_subdir.mkdir()
            (keep_subdir / "existing.md").write_text("existing", encoding="utf-8")

            with scrape_errors.scrape_workdir(user_dir) as work_root:
                self.assertTrue(work_root.exists())
                self.assertEqual(work_root.parent.resolve(), user_dir.resolve())
                (work_root / "clone.txt").write_text("temp", encoding="utf-8")

            # User directory and pre-existing contents remain intact; scraper subdir is gone
            self.assertFalse(work_root.exists())
            self.assertTrue(user_dir.exists())
            self.assertEqual(keep_file.read_text(encoding="utf-8"), "do not delete")
            self.assertTrue((keep_subdir / "existing.md").exists())

    def test_user_workdir_cleaned_on_exception(self):
        with tempfile.TemporaryDirectory() as user_tmp:
            user_dir = Path(user_tmp)
            keep_file = user_dir / "keep.txt"
            keep_file.write_text("safe", encoding="utf-8")
            created = None
            with self.assertRaises(RuntimeError):
                with scrape_errors.scrape_workdir(user_dir) as work_root:
                    created = work_root
                    raise RuntimeError("boom")
            self.assertIsNotNone(created)
            self.assertFalse(created.exists())
            self.assertTrue(keep_file.exists())

    def test_default_workdir_creates_and_cleans_tempdir(self):
        with scrape_errors.scrape_workdir(None) as work_root:
            self.assertTrue(work_root.exists())
            (work_root / "temp.txt").write_text("x", encoding="utf-8")
        self.assertFalse(work_root.exists())


class CodeValidationTest(unittest.TestCase):
    def test_rejects_non_code_phrases_and_language_tags(self):
        bad_codes = [
            "Not enabled",
            "Not available",
            "Soft Reboot",
            "Hard Reboot",
            "Success (no reboot)",
            "Fast Retry",
            "ENU",
            "CHS",
            "FRA",
            "YES",
            "Active",
            "Warning",
            "Error",
            "Signing required",
            "HTTP 500 or 503",
        ]
        for code in bad_codes:
            self.assertFalse(scrape_errors.is_valid_error_code(code), f"Should reject {code!r}")

    def test_accepts_legitimate_error_codes(self):
        good_codes = [
            "AADSTS50001",
            "0x80cf0001",
            "0x80070005",
            "-2147024891",
            "0",
            "1603",
            "3010",
            "ERROR_SUCCESS_REBOOT_REQUIRED",
            "WU_E_CALL_CANCELLED",
            "OM_S_REBOOT_REQUIRED",
            "Request_BadRequest",
            "SchemaError_AllOf",
            "BotIdIsNotGuid",
            "InvalidPolicyId",
            "Forbidden",
            "Unauthorized",
            "5.1.1",
            "550 5.1.20",
            "432 4.3.2",
            "4.7.500-699",
            "-2147418113, 0x8000ffff",
            "0x80240438, 0x80CF0438",
        ]
        for code in good_codes:
            self.assertTrue(scrape_errors.is_valid_error_code(code), f"Should accept {code!r}")

    def test_is_valid_entry_rejects_empty_message_and_description(self):
        self.assertFalse(scrape_errors.is_valid_entry({
            "code": "0x87D54FB0",
            "message": "",
            "description": "",
            "resolution": "",
        }))
        self.assertFalse(scrape_errors.is_valid_entry({
            "code": "0x80CF0437",
            "message": "   ",
            "description": "",
            "resolution": "Check clock",
        }))
        self.assertTrue(scrape_errors.is_valid_entry({
            "code": "0x80cf0001",
            "message": "Enrollment failed due to network error.",
            "description": "",
            "resolution": "",
        }))
        self.assertTrue(scrape_errors.is_valid_entry({
            "code": "5.1.1",
            "message": "",
            "description": "Bad destination mailbox address.",
            "resolution": "",
        }))


if __name__ == "__main__":
    unittest.main()
