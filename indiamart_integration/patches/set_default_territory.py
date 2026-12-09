import frappe


def execute():
    """Keep current behaviour after adding the Default Territory setting."""
    if frappe.db.get_single_value("Indiamart Integration Settings", "default_territory"):
        return
    if frappe.db.exists("Territory", "Electronica-2026"):
        frappe.db.set_single_value(
            "Indiamart Integration Settings", "default_territory", "Electronica-2026"
        )
