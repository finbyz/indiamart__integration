"""Indiamart API Log was a child table of Indiamart Integration Settings.

It is now a standalone doctype that uses the same table (`tabIndiamart API Log`),
so the existing rows keep their names and timestamps and nothing has to be copied.
This patch only clears the leftover parent columns so the old rows are
plain, standalone log records. The Logs table field on the settings doctype
is removed by the doctype sync itself.
"""

import frappe

TABLE = "tabIndiamart API Log"


def execute():
    if not frappe.db.has_column("Indiamart API Log", "parenttype"):
        return

    frappe.db.sql(
        f"""
        UPDATE `{TABLE}`
        SET parent = NULL, parenttype = NULL, parentfield = NULL
        WHERE parenttype = 'Indiamart Integration Settings'
        """
    )
    frappe.db.commit()
