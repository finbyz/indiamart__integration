"""One-time script: fill Company Name on IndiaMART leads created without one.

Leads created between 8 Dec 2026 and the Company Name fix have an empty
company_name. IndiaMART's own response is still in the Indiamart API Log, so the
organisation (SENDER_COMPANY) is read from there by UNIQUE_QUERY_ID.

Only leads with an empty company_name are touched, and only when IndiaMART sent an
organisation. Leads where IndiaMART sent none stay as they are.

Run a dry run first (default, changes nothing):

    bench --site alcop.m.frappe.cloud execute indiamart_integration.scripts.backfill_company_name.run

Then apply:

    bench --site alcop.m.frappe.cloud execute indiamart_integration.scripts.backfill_company_name.run --kwargs "{'dry_run': 0}"
"""

import json

import frappe


def run(dry_run=1, from_date="2026-12-08"):
    dry_run = int(dry_run)

    leads = frappe.get_all(
        "Lead",
        filters={
            "indiamart_query_id": ["is", "set"],
            "company_name": ["is", "not set"],
            "creation": [">=", from_date],
        },
        fields=["name", "indiamart_query_id"],
        limit_page_length=0,
    )
    wanted = {str(lead.indiamart_query_id): lead.name for lead in leads}

    org_by_query_id = {}
    logs = frappe.get_all(
        "Indiamart API Log",
        filters={
            "creation": [">=", from_date],
            "request_type": ["like", "Fetch CRM Leads%"],
            "status": "Success",
            "response_payload": ["like", "%UNIQUE_QUERY_ID%"],
        },
        fields=["response_payload"],
        limit_page_length=0,
    )
    for log in logs:
        try:
            rows = json.loads(log.response_payload).get("RESPONSE") or []
        except (TypeError, ValueError):
            continue
        for row in rows:
            query_id = str(row.get("UNIQUE_QUERY_ID") or "")
            org = (row.get("SENDER_COMPANY") or "").strip()
            if query_id in wanted and org:
                org_by_query_id[query_id] = org

    has_title = frappe.get_meta("Lead").has_field("title")
    updated = 0
    for query_id, org in org_by_query_id.items():
        lead_name = wanted[query_id]
        print(f"{'WOULD SET' if dry_run else 'SET'} {lead_name}: {org}")
        if dry_run:
            continue
        values = {"company_name": org}
        if has_title:
            values["title"] = org
        frappe.db.set_value("Lead", lead_name, values, update_modified=False)
        updated += 1

    if not dry_run:
        frappe.db.commit()

    print(
        f"Leads without Company Name: {len(leads)}. "
        f"IndiaMART sent an organisation for {len(org_by_query_id)}. "
        f"{'Dry run, nothing changed.' if dry_run else f'Updated {updated}.'}"
    )
