# Copyright (c) 2026, sakthi123msd@gmail.com and contributors
# For license information, please see license.txt
"""One-time, resumable, non-destructive content-type backfill for objects already
on S3 that were written before ContentType was set (stored as octet-stream).

Public files have no read-time MIME self-heal (they 302-redirect to the raw S3
object), so this is the ONLY remediation for old public objects (N14)."""

import frappe
from frappe.utils import sbool

from frappe_s3_integration.s3_core import getS3Connection, _guess_content_type, get_proxy_url

OCTET = ("binary/octet-stream", "application/octet-stream", "", None)
MAX_SINGLE_COPY = 5 * 1024 ** 3  # S3 single-operation copy limit (M6)


@frappe.whitelist()
def backfill_content_types(dry_run=True):
	"""Re-tag octet-stream objects with a guessed content-type via server-side
	copy_object (MetadataDirective=REPLACE). Non-destructive (invariant 4); each
	object is isolated so one failure can't abort the run (M6). Re-runnable —
	already-correct objects are skipped."""
	if not frappe.has_permission("AWS S3 Settings", "write"):
		frappe.throw("Not permitted", frappe.PermissionError)
	dry_run = sbool(dry_run)
	conn = getS3Connection()
	if conn.s3_settings.disable_s3_operations:
		frappe.throw("S3 operations are disabled")

	out = {"dry_run": bool(dry_run)}
	for bucket_name, is_public in [(conn.public_bucket, True), (conn.private_bucket, False)]:
		if not bucket_name:
			continue
		scanned = fixed = errors = 0
		for obj in conn.list_objects(bucket_name):
			key = obj["Key"]
			scanned += 1
			try:
				if obj.get("Size", 0) > MAX_SINGLE_COPY:
					frappe.log_error(f"Skip >5GB object: {bucket_name}/{key}", "S3 Backfill")
					errors += 1
					continue
				head = conn.connection.head_object(Bucket=bucket_name, Key=key)
				if head.get("ContentType") not in OCTET:
					continue
				new_ct = _guess_content_type(key)
				if new_ct == "application/octet-stream":
					continue  # nothing better to set
				fixed += 1
				if dry_run:
					continue
				params = {
					"Bucket": bucket_name,
					"Key": key,
					"CopySource": {"Bucket": bucket_name, "Key": key},
					"ContentType": new_ct,
					"MetadataDirective": "REPLACE",
				}
				if head.get("Metadata"):  # REPLACE drops unspecified metadata — carry user metadata forward
					params["Metadata"] = head["Metadata"]
				if is_public:
					params["ACL"] = "public-read"
				conn.connection.copy_object(**params)
			except Exception:
				errors += 1
				frappe.log_error(frappe.get_traceback(), f"S3 Backfill failed: {bucket_name}/{key}")
		out[bucket_name] = {"scanned": scanned, "fixed": fixed, "errors": errors}
	return out


def repoint_old_links(dry_run=True):
	"""One-time, re-runnable: documents that still hold the local url of a file that is on S3 get
	its proxy url. Run with `bench execute`.

	Only an exact url whose S3 key exists is replaced, so a link opens the same file as before. A url
	that a local File still owns is left: the name was used again for a newer file. A link whose file
	is gone stays as it is and is only counted."""
	dry_run = sbool(dry_run)
	out = {}
	for doctype, field in _get_attach_columns():
		rows = frappe.db.sql(
			f"""select name, `{field}` as url from `tab{doctype}`
			where `{field}` like '/files/%%' or `{field}` like '/private/files/%%'""",
			as_dict=True,
		)
		if not rows:
			continue
		targets = _get_s3_targets({row.url for row in rows})
		counts = out.setdefault(f"{doctype}.{field}", {"repointed": 0, "local": 0, "no_file": 0})
		for row in rows:
			target = targets.get(row.url)
			if not target or target == "local":
				counts["local" if target else "no_file"] += 1
				continue
			counts["repointed"] += 1
			if not dry_run:
				# The url in the filter keeps a value that a user changed in the meantime.
				frappe.db.set_value(doctype, {"name": row.name, field: row.url}, field, target, update_modified=False)
		if not dry_run:
			frappe.db.commit()
	return {"dry_run": bool(dry_run), **out}


def _get_attach_columns():
	"""(doctype, field) of every stored Attach field, standard and custom, outside File and Singles."""
	columns = []
	for source, parent in (("DocField", "parent"), ("Custom Field", "dt")):
		for row in frappe.get_all(
			source, filters={"fieldtype": ["in", ["Attach", "Attach Image"]]}, fields=[f"{parent} as dt", "fieldname"]
		):
			meta = frappe.db.get_value("DocType", row.dt, ["issingle", "is_virtual"], as_dict=True)
			if meta and not meta.issingle and not meta.is_virtual and row.dt != "File":
				if frappe.db.has_column(row.dt, row.fieldname):
					columns.append((row.dt, row.fieldname))
	return sorted(set(columns))


def _get_s3_targets(urls):
	"""{old url: proxy url, or "local" when a File still has that url}."""
	urls = list(urls)
	targets = {}
	for start in range(0, len(urls), 500):
		chunk = urls[start : start + 500]
		keys = {url.lstrip("/"): url for url in chunk}
		for file in frappe.get_all(
			"File",
			filters={"custom_s3_key": ["in", list(keys)], "custom_is_s3_uploaded": 1},
			fields=["name", "file_name", "custom_s3_key"],
			order_by="creation asc",
		):
			# SQL folds case: only the byte-exact key is this url. The oldest File wins, as in local_fallback.
			if url := keys.get(file.custom_s3_key):
				targets.setdefault(url, get_proxy_url(file.name, file.file_name))
		for url in frappe.get_all("File", filters={"file_url": ["in", chunk]}, pluck="file_url"):
			targets[url] = "local"
	return targets
