"""One-time script: recreate IndiaMART leads that were fetched but never saved.

Between March and 14 Dec 2026 some IndiaMART enquiries were returned by the API
(and are still stored in the Indiamart API Log) but no Lead was created: batches
lost to lock-wait timeouts, and rows that failed Customer/Address validation.

For every such enquiry this runs the same code the live sync uses (Lead, Contact,
Default Territory, optional Customer/Address), so the result matches a normal sync.

By default an enquiry is skipped when the person (same mobile or email) already
has a Lead, because those were merged by the old duplicate check and are not
lost contacts. Pass include_repeat_enquiries=1 to create those too.

Safe to re-run: enquiries that already have a Lead (by query id) are skipped.
Assignment rules and emails are muted while it runs, so the sales team is not
flooded with notifications for old enquiries.

Dry run first (default, changes nothing):

    bench --site alcop.m.frappe.cloud execute indiamart_integration.scripts.recreate_missing_leads.run

Apply:

    bench --site alcop.m.frappe.cloud execute indiamart_integration.scripts.recreate_missing_leads.run --kwargs "{'dry_run': 0}"
"""

import json

import frappe


def _digits(value):
    return "".join(ch for ch in (value or "") if ch.isdigit())[-10:]


def _month_ranges(from_date):
    """(start, end) date pairs, one per calendar month, from from_date to today."""
    start = frappe.utils.getdate(from_date)
    today = frappe.utils.getdate(frappe.utils.today())
    ranges = []
    month_start = frappe.utils.get_first_day(start)
    while month_start <= today:
        next_month = frappe.utils.add_months(month_start, 1)
        ranges.append((max(month_start, start), next_month))
        month_start = next_month
    return ranges


def _collect_rows(from_date):
    """Latest copy of every enquiry IndiaMART returned, keyed by UNIQUE_QUERY_ID."""
    rows = {}
    for start, end in _month_ranges(from_date):
        logs = frappe.get_all(
            "Indiamart API Log",
            filters={
                "time": ["between", [str(start), str(end)]],
                "request_type": ["like", "Fetch CRM Leads%"],
                "status": "Success",
                "response_payload": ["like", "%UNIQUE_QUERY_ID%"],
            },
            fields=["response_payload"],
            order_by="time asc",
            limit_page_length=0,
        )
        for log in logs:
            try:
                response = json.loads(log.response_payload).get("RESPONSE") or []
            except (TypeError, ValueError):
                continue
            for row in response:
                query_id = str(row.get("UNIQUE_QUERY_ID") or "").strip()
                if query_id:
                    rows[query_id] = row
    return rows


def _person_has_lead(row):
    mobile = _digits(row.get("SENDER_MOBILE"))
    email = (row.get("SENDER_EMAIL") or "").strip().lower()
    if email and frappe.db.exists("Lead", {"email_id": email}):
        return True
    if mobile and frappe.db.exists("Lead", {"mobile_no": ["like", f"%{mobile}"]}):
        return True
    return False


def run(dry_run=1, from_date="2026-03-01", include_repeat_enquiries=0):
    dry_run = int(dry_run)
    include_repeat_enquiries = int(include_repeat_enquiries)

    rows = _collect_rows(from_date)
    have = set(
        frappe.get_all(
            "Lead",
            filters={"indiamart_query_id": ["is", "set"]},
            pluck="indiamart_query_id",
            limit_page_length=0,
        )
    )
    missing = {qid: row for qid, row in rows.items() if qid not in have}

    to_create, repeat = {}, 0
    for qid, row in missing.items():
        if not include_repeat_enquiries and _person_has_lead(row):
            repeat += 1
            continue
        to_create[qid] = row

    print(
        f"Enquiries returned by IndiaMART since {from_date}: {len(rows)}. "
        f"Already have a Lead: {len(rows) - len(missing)}. "
        f"Missing: {len(missing)} "
        f"(repeat enquiries from a person who already has a Lead, skipped: {repeat}). "
        f"To create: {len(to_create)}."
    )

    if dry_run:
        for qid, row in list(to_create.items())[:25]:
            print(
                f"WOULD CREATE {qid} {row.get('QUERY_TIME')} "
                f"{row.get('SENDER_NAME') or '-'} / {row.get('SENDER_COMPANY') or '-'}"
            )
        print("Dry run, nothing changed.")
        return

    settings = frappe.get_single("Indiamart Integration Settings")
    make_customer = frappe.utils.cint(settings.get("create_customer_and_address"))

    # Mute assignment rules and emails for old enquiries.
    previous_patch, previous_mute = frappe.flags.in_patch, frappe.flags.mute_emails
    frappe.flags.in_patch = True
    frappe.flags.mute_emails = True

    created, failed = 0, []
    try:
        for qid, row in to_create.items():
            try:
                lead_name, is_new = settings._get_or_create_lead(row)
                frappe.db.commit()
                created += int(is_new)

                try:
                    settings._ensure_lead_contact(row, lead_name)
                    frappe.db.commit()
                except Exception:
                    frappe.db.rollback()
                    failed.append((qid, "contact", frappe.get_traceback().splitlines()[-1]))

                if make_customer:
                    try:
                        customer, _c = settings._get_or_create_customer(row)
                        address, _a = settings._get_or_create_address(row, customer)
                        settings._ensure_address_links(address, "Lead", lead_name)
                        frappe.db.commit()
                    except Exception:
                        frappe.db.rollback()
                        failed.append(
                            (qid, "customer/address", frappe.get_traceback().splitlines()[-1])
                        )
            except Exception:
                frappe.db.rollback()
                failed.append((qid, "lead", frappe.get_traceback().splitlines()[-1]))
    finally:
        frappe.flags.in_patch, frappe.flags.mute_emails = previous_patch, previous_mute

    print(f"Created {created} Leads. Problems: {len(failed)}.")
    for qid, part, err in failed:
        print(f"  {qid} [{part}] {err[:160]}")
