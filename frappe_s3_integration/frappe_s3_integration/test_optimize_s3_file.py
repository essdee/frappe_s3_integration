# Copyright (c) 2026, sakthi123msd@gmail.com and Contributors
# See license.txt
"""Frappe's Optimize must work for S3-backed Files: the smaller image goes back to the
same S3 object and the File keeps its proxy url."""

import io
import random
from unittest.mock import MagicMock, patch

import frappe
from frappe.tests.utils import FrappeTestCase
from PIL import Image

from frappe_s3_integration import s3_core
from frappe_s3_integration.overrides import S3File

PROXY_URL = "/api/method/frappe_s3_integration.s3_core.serve_file/scan.jpg?fid=f1"


def _noisy_jpeg(width=2400, height=3200):
	image = Image.new("L", (width, height))
	rng = random.Random(7)
	image.putdata([rng.randrange(256) for _ in range(width * height)])
	buffer = io.BytesIO()
	image.convert("RGB").save(buffer, "JPEG", quality=95)
	return buffer.getvalue()


def _s3_file(**fields):
	return S3File({
		"doctype": "File", "name": "f1", "file_name": "scan.jpg", "file_url": PROXY_URL, "is_private": 1,
		"custom_is_s3_uploaded": 1, "custom_s3_key": "private/files/scan.jpg", "custom_s3_bucket_name": "prv",
		**fields,
	})


def _connection(content):
	conn = MagicMock()
	conn.s3_settings.disable_s3_operations = 0
	conn.get_file_from_bucket.return_value = {"Body": io.BytesIO(content)}
	return conn


class TestOptimizeS3File(FrappeTestCase):
	def setUp(self):
		self.original = _noisy_jpeg()
		self.doc = _s3_file(file_size=len(self.original))
		self.conn = _connection(self.original)
		patches = (
			patch.object(s3_core, "getS3Connection", return_value=self.conn),
			patch.object(S3File, "save"),
			patch.object(S3File, "validate_file_url_matches_record"),
			patch.object(frappe.db, "set_value"),
		)
		for p in patches:
			p.start()
			self.addCleanup(p.stop)

	def test_optimize_replaces_the_s3_object_and_keeps_the_url(self):
		self.doc.optimize_file()

		self.conn.update_file_in_bucket.assert_called_once()
		args, kwargs = self.conn.update_file_in_bucket.call_args
		uploaded = args[0].getvalue()
		self.assertEqual(args[1:], ("prv", "private/files/scan.jpg"))
		self.assertEqual(kwargs["content_type"], "image/jpeg")
		self.assertFalse(kwargs["allow_public"])
		self.assertLess(len(uploaded), len(self.original))
		self.assertLessEqual(max(Image.open(io.BytesIO(uploaded)).size), 1024)
		self.assertEqual(self.doc.file_url, PROXY_URL)
		self.assertEqual(self.doc.file_size, len(uploaded))
		S3File.save.assert_called_once()

	def test_files_sharing_the_object_get_the_new_size(self):
		self.doc.optimize_file()

		filters, values = frappe.db.set_value.call_args.args[1:3]
		self.assertEqual(filters["custom_s3_key"], "private/files/scan.jpg")
		self.assertEqual(filters["name"], ["!=", "f1"])
		self.assertEqual(values["file_size"], self.doc.file_size)
		self.assertEqual(values["content_hash"], self.doc.content_hash)

	def test_disabled_s3_refuses_to_rewrite(self):
		self.conn.s3_settings.disable_s3_operations = 1

		with self.assertRaises(frappe.ValidationError):
			self.doc.save_file(content=b"new bytes", overwrite=True)
		self.conn.update_file_in_bucket.assert_not_called()

	def test_local_files_keep_core_behaviour(self):
		doc = _s3_file(custom_is_s3_uploaded=0, custom_s3_key=None)

		with patch("frappe.core.doctype.file.file.File.save_file", return_value={}) as core_save:
			doc.save_file(content=b"x", overwrite=True)
		core_save.assert_called_once()
		self.conn.update_file_in_bucket.assert_not_called()
