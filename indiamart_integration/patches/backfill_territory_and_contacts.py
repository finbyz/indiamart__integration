"""One-time backfill for existing IndiaMART leads.

* Sets Territory "Electronica-2026" on IndiaMART leads that have no territory.
* Creates a Contact (Name, Mobile, Email) linked to each IndiaMART lead that has none.
"""

import frappe

from indiamart_integration.indiamart_integration.doctype.indiamart_integration_settings.indiamart_integration_settings import (
    INDIAMART_TERRITORY,
)


def execute():
    if not frappe.db.exists("Territory", INDIAMART_TERRITORY):
        print(f"Territory {INDIAMART_TERRITORY} not found, skipping backfill")
        return

    settings = frappe.get_single("Indiamart Integration Settings")

    leads = frappe.get_all(
        "Lead",
        filters={"indiamart_query_id": ["is", "set"]},
        fields=["name", "first_name", "lead_name", "company_name", "email_id", "mobile_no", "territory"],
    )

    for i, lead in enumerate(leads, 1):
        if not lead.territory:
            frappe.db.set_value(
                "Lead", lead.name, "territory", INDIAMART_TERRITORY, update_modified=False
            )

        has_contact = frappe.db.exists(
            "Dynamic Link",
            {"link_doctype": "Lead", "link_name": lead.name, "parenttype": "Contact"},
        )
        if not has_contact:
            row = {
                "SENDER_NAME": lead.first_name or lead.lead_name,
                "SENDER_COMPANY": lead.company_name,
                "SENDER_EMAIL": lead.email_id,
                "SENDER_MOBILE": lead.mobile_no,
            }
            try:
                settings._ensure_lead_contact(row, lead.name)
            except Exception:
                frappe.log_error(frappe.get_traceback(), f"Backfill contact failed: {lead.name}")

        if i % 200 == 0:
            frappe.db.commit()

    frappe.db.commit()
