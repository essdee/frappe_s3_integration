from unittest.mock import MagicMock, patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils.jinja import safe_render_flags

from frappe_s3_integration import s3_core


class TestConnectInPrint(FrappeTestCase):
	def connect(self, get_password):
		settings = MagicMock(disable_s3_operations=0, aws_key="key", aws_secret="***", region="r", s3_bucket_details=[])
		settings.get.side_effect = {"aws_key": "key", "region": "r", "disable_s3_operations": 0}.get
		settings.get_password.side_effect = get_password
		with (
			patch.dict(frappe.conf, {"developer_mode": 0}),
			patch.object(s3_core.frappe, "get_single", return_value=settings),
			patch.object(s3_core.s3, "client") as client,
		):
			s3_core.S3Connection()
		return client

	def test_first_connection_inside_a_print_reads_the_secret(self):
		seen = []
		with safe_render_flags():
			client = self.connect(lambda field: seen.append(frappe.flags.in_render_safe_exec) or "secret")
			self.assertEqual(frappe.flags.in_render_safe_exec, 1)
		self.assertEqual(seen, [0])
		self.assertEqual(client.call_args.kwargs["aws_secret_access_key"], "secret")

	def test_guard_is_back_after_a_failed_read(self):
		with safe_render_flags():
			with self.assertRaises(ValueError):
				self.connect(MagicMock(side_effect=ValueError))
			self.assertEqual(frappe.flags.in_render_safe_exec, 1)
