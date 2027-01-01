from unittest.mock import MagicMock, patch

import frappe
from frappe.tests.utils import FrappeTestCase

from frappe_s3_integration.frappe_s3_integration import backfill

PKG = "frappe_s3_integration.frappe_s3_integration.backfill"


class TestRepointOldLinks(FrappeTestCase):
	def run_it(self, dry_run):
		rows = [
			frappe._dict(name="A", url="/private/files/a.pdf"),
			frappe._dict(name="B", url="/private/files/gone.pdf"),
			frappe._dict(name="C", url="/files/again.pdf"),
			frappe._dict(name="D", url="/files/Case.pdf"),
		]
		on_s3 = [
			frappe._dict(name="F1", file_name="a.pdf", custom_s3_key="private/files/a.pdf"),
			frappe._dict(name="F2", file_name="a.pdf", custom_s3_key="private/files/a.pdf"),
			frappe._dict(name="F3", file_name="again.pdf", custom_s3_key="files/again.pdf"),
			frappe._dict(name="F4", file_name="case.pdf", custom_s3_key="files/case.pdf"),
		]
		with (
			patch(f"{PKG}._get_attach_columns", return_value=[("ZZ Doc", "pdf")]),
			patch(f"{PKG}.frappe.get_all", side_effect=lambda *a, **k: ["/files/again.pdf"] if k.get("pluck") else on_s3),
			patch(f"{PKG}.frappe.db", new=MagicMock()) as db,
		):
			db.sql.return_value = rows
			return backfill.repoint_old_links(dry_run), db

	def test_only_a_link_whose_file_is_on_s3_changes(self):
		out, db = self.run_it(dry_run=False)
		self.assertEqual(out["ZZ Doc.pdf"], {"repointed": 1, "local": 1, "no_file": 2})
		(doctype, filters, field, value), _kwargs = db.set_value.call_args
		self.assertEqual((doctype, filters, field), ("ZZ Doc", {"name": "A", "pdf": "/private/files/a.pdf"}, "pdf"))
		self.assertTrue(value.endswith("file_id=F1"))
		self.assertEqual(db.set_value.call_count, 1)

	def test_dry_run_writes_nothing(self):
		out, db = self.run_it(dry_run=True)
		self.assertEqual(out["ZZ Doc.pdf"]["repointed"], 1)
		db.set_value.assert_not_called()
		db.commit.assert_not_called()
