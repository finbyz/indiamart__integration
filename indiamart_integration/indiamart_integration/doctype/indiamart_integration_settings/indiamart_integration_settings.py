# Copyright (c) 2026, Finbyz Tech Pvt Ltd and contributors
# For license information, please see license.txt

import json
import re
from datetime import datetime
from typing import Any

import frappe
from frappe import _
from frappe.integrations.utils import make_get_request
from frappe.model.document import Document
from frappe.utils import (
    add_to_date,
    cint,
    get_datetime,
    now_datetime,
    time_diff_in_seconds,
)

RATE_LIMIT_BUFFER_SECONDS = 20


class IndiamartIntegrationSettings(Document):
    def validate(self):
        self.sync_time = max(cint(self.sync_time or 5), 5)

    @frappe.whitelist()
    def sync_indiamart_leads(
        self,
        start_time: str | None = None,
        end_time: str | None = None,
        create_records: int = 1,
        trigger_source: str = "Manual",
        use_date_only: int | None = None,
    ):
        if not cint(self.get("enable")):
            return {
                "processed_rows": 0,
                "created_customer": 0,
                "created_address": 0,
                "created_lead": 0,
                "status": "Skipped",
                "message": _(
                    "IndiaMart Integration is disabled. Enable it in Indiamart Integration Settings."
                ),
            }

        create_records = int(create_records if create_records is not None else 1)
        trigger_source = self._normalize_trigger_source(trigger_source)
        fetch_request_type = f"Fetch CRM Leads ({trigger_source})"
        process_request_type = f"Process CRM Lead ({trigger_source})"

        if use_date_only in (None, ""):
            day_wise = cint(self.get("day_wise"))
        else:
            day_wise = cint(use_date_only)

        is_due, due_message = self._is_sync_due(day_wise=day_wise)
        if not is_due:
            self._append_log(
                request_type=fetch_request_type,
                endpoint=(self.get("api_end_point") or "").strip(),
                status="Skipped",
                error_message=due_message,
            )
            frappe.db.commit()
            return {
                "processed_rows": 0,
                "created_customer": 0,
                "created_address": 0,
                "created_lead": 0,
                "status": "Skipped",
                "message": due_message,
            }

        endpoint = self._get_endpoint()
        api_key = self._get_api_key()
        start_dt, end_dt = self._get_time_window(
            start_time, end_time, day_wise=day_wise
        )

        params: dict = {"glusr_crm_key": api_key}
        if start_dt:
            params["start_time"] = self._format_indiamart_datetime(
                start_dt, date_only=bool(day_wise)
            )
        if end_dt:
            params["end_time"] = self._format_indiamart_datetime(
                end_dt, date_only=bool(day_wise)
            )

        request_payload = self._to_json(self._redact_sensitive_params(params))
        try:
            response = make_get_request(endpoint, params=params)
            is_success, api_message = self._validate_api_response(response)
            if not is_success:
                self._append_log(
                    request_type=fetch_request_type,
                    endpoint=endpoint,
                    request_payload=request_payload,
                    response_payload=self._to_json(response),
                    status="Failed",
                    error_message=api_message,
                )
                frappe.db.commit()
                return {
                    "processed_rows": 0,
                    "created_customer": 0,
                    "created_address": 0,
                    "created_lead": 0,
                    "status": "Failed",
                    "message": api_message,
                }
            rows = self._extract_response_rows(response)
        except Exception:
            self._append_log(
                request_type=fetch_request_type,
                endpoint=endpoint,
                request_payload=request_payload,
                status="Failed",
                error_message=frappe.get_traceback(),
            )
            frappe.db.commit()
            raise

        self._append_log(
            request_type=fetch_request_type,
            endpoint=endpoint,
            request_payload=request_payload,
            response_payload=self._to_json(response),
            status="Success",
        )
        frappe.db.commit()
        self.db_set("last_sync_on", now_datetime(), update_modified=False)
        frappe.db.commit()

        created_customer = 0
        created_address = 0
        created_lead = 0
        processed = 0

        for row in rows:
            processed += 1
            status = "Success"
            error_message = ""
            result: dict[str, Any] = {}

            try:
                if create_records:
                    # 1. The Lead always comes first, so a Customer or Address
                    #    problem can never stop an IndiaMART lead from landing.
                    lead_name, is_new_lead = self._get_or_create_lead(row)
                    created_lead += int(is_new_lead)
                    result["lead"] = lead_name
                    frappe.db.commit()

                    # 2. Contact (Name, Mobile, Email) linked to the Lead.
                    try:
                        result["contact"] = self._ensure_lead_contact(row, lead_name)
                        frappe.db.commit()
                    except Exception:
                        frappe.db.rollback()
                        status = "Failed"
                        error_message += (
                            "Contact creation failed (Lead was saved):\n"
                            + frappe.get_traceback()
                            + "\n"
                        )

                    # 3. Optional Customer and Address. Failures here are logged
                    #    but the Lead is already saved.
                    if cint(self.get("create_customer_and_address")):
                        try:
                            customer_name, is_new_customer = self._get_or_create_customer(row)
                            address_name, is_new_address = self._get_or_create_address(
                                row, customer_name
                            )
                            self._ensure_address_links(address_name, "Lead", lead_name)
                            frappe.db.commit()
                            created_customer += int(is_new_customer)
                            created_address += int(is_new_address)
                            result["customer"] = customer_name
                            result["address"] = address_name
                        except Exception:
                            frappe.db.rollback()
                            status = "Failed"
                            error_message += (
                                "Customer/Address creation failed (Lead was saved):\n"
                                + frappe.get_traceback()
                            )
            except Exception:
                frappe.db.rollback()
                status = "Failed"
                error_message = frappe.get_traceback()

            self._append_log(
                request_type=process_request_type,
                endpoint=endpoint,
                request_payload=self._to_json(row),
                response_payload=self._to_json(result) if result else None,
                status=status,
                error_message=error_message,
            )

        frappe.db.commit()
        self.db_set("last_sync_on", now_datetime(), update_modified=False)
        frappe.db.commit()

        return {
            "processed_rows": processed,
            "created_customer": created_customer,
            "created_address": created_address,
            "created_lead": created_lead,
        }

    def _get_api_key(self) -> str:
        api_secret = self.get_password("api_secret", raise_exception=False)
        api_key = (api_secret or self.api_key or "").strip()
        if not api_key:
            frappe.throw(
                _("Set API Key or API Secret in Indiamart Integration Settings")
            )
        return api_key

    def _get_endpoint(self) -> str:
        endpoint = (self.get("api_end_point") or "").strip()
        if not endpoint:
            frappe.throw(_("Set API End Point in Indiamart Integration Settings"))
        return endpoint

    def _get_time_window(
        self, start_time: str | None, end_time: str | None, day_wise: int = 0
    ) -> tuple[datetime | None, datetime | None]:
        max_seconds = 7 * 24 * 60 * 60

        if day_wise:
            # Day-wise mode: use explicit dates or default to today (midnight-to-midnight)
            if start_time:
                start_dt = get_datetime(start_time).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
            else:
                start_dt = now_datetime().replace(
                    hour=0, minute=0, second=0, microsecond=0
                )

            if end_time:
                end_dt = get_datetime(end_time).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
            else:
                end_dt = start_dt  # same day — IndiaMart returns full-day data

            if start_dt > end_dt:
                frappe.throw(_("Start Time cannot be greater than End Time"))
            if (end_dt - start_dt).total_seconds() > max_seconds:
                frappe.throw(
                    _(
                        "Maximum allowed difference between Start Time and End Time is 7 days"
                    )
                )
            return start_dt, end_dt

        else:
            # Minute-wise mode
            if start_time or end_time:
                # Explicit window provided — use it
                end_dt = get_datetime(end_time) if end_time else now_datetime()
                start_dt = (
                    get_datetime(start_time)
                    if start_time
                    else add_to_date(
                        end_dt,
                        minutes=-max(cint(self.sync_time or 5), 5),
                        as_datetime=True,
                    )
                )
                if start_dt > end_dt:
                    frappe.throw(_("Start Time cannot be greater than End Time"))
                if (end_dt - start_dt).total_seconds() > max_seconds:
                    frappe.throw(
                        _(
                            "Maximum allowed difference between Start Time and End Time is 7 days"
                        )
                    )
                return start_dt, end_dt
            else:
                # Automatic rolling sync window

                current_time = now_datetime()

                last_success = frappe.db.sql("""
                    SELECT time
                    FROM `tabIndiamart API Log`
                    WHERE
                        request_type LIKE 'Fetch CRM Leads%%'
                        AND status = 'Success'
                    ORDER BY time DESC
                    LIMIT 1
                """, as_dict=1)

                if last_success:
                    previous_end = get_datetime(last_success[0].time)

                    # IndiaMART Strategy-2 overlap protection
                    start_dt = add_to_date(
                        previous_end,
                        minutes=-5,
                        as_datetime=True,
                    )
                else:
                    start_dt = add_to_date(
                        current_time,
                        minutes=-max(cint(self.sync_time or 5), 5),
                        as_datetime=True,
                    )

                end_dt = current_time

                return start_dt, end_dt

    def _format_indiamart_datetime(
        self, value: datetime, date_only: bool = False
    ) -> str:
        if date_only:
            return value.strftime("%d-%b-%Y")
        return value.strftime("%d-%m-%Y%H:%M:%S")

    def _normalize_trigger_source(self, trigger_source: str | None = None) -> str:
        trigger_source = (trigger_source or "Manual").strip().lower()
        if trigger_source in ("auto", "scheduler", "scheduled", "cron"):
            return "Auto"
        return "Manual"

    def _is_sync_due(self, day_wise: int = 0) -> tuple[bool, str]:
        last_fetch_attempt_on = self._get_last_fetch_attempt_on()
        last_sync_on = (
            get_datetime(self.get("last_sync_on"))
            if self.get("last_sync_on")
            else None
        )
        last_hit_on = max(
            [dt for dt in (last_fetch_attempt_on, last_sync_on) if dt],
            default=None,
        )
        if not last_hit_on:
            return True, ""

        interval_minutes = max(cint(self.sync_time or 5), 5)
        elapsed_seconds = time_diff_in_seconds(
            now_datetime(), last_hit_on
        )
        remaining_seconds = (
            interval_minutes * 60 + RATE_LIMIT_BUFFER_SECONDS
        ) - elapsed_seconds
        if remaining_seconds > 0:
            remaining_mins = int((remaining_seconds + 59) // 60)
            return False, _("Please wait {0} minute(s) before next sync.").format(
                remaining_mins
            )

        return True, ""

    def _get_last_fetch_attempt_on(self) -> datetime | None:
        last_fetch_attempt = frappe.db.sql(
            """
            SELECT time
            FROM `tabIndiamart API Log`
            WHERE
                request_type LIKE 'Fetch CRM Leads%%'
                AND status != 'Skipped'
                AND time IS NOT NULL
            ORDER BY time DESC
            LIMIT 1
            """,
            as_dict=1,
        )
        if not last_fetch_attempt:
            return None
        return get_datetime(last_fetch_attempt[0].time)

    def _extract_response_rows(self, response: Any) -> list[dict]:
        if isinstance(response, list):
            return [row for row in response if isinstance(row, dict)]

        if isinstance(response, dict):
            for key in ("RESPONSE", "response", "DATA", "data", "RESULT", "result"):
                value = response.get(key)
                if isinstance(value, list):
                    return [row for row in value if isinstance(row, dict)]
            if any(
                key in response
                for key in (
                    "UNIQUE_QUERY_ID",
                    "SENDER_EMAIL",
                    "SENDER_MOBILE",
                    "QUERY_MESSAGE",
                )
            ):
                return [response]
            return []

        return []

    def _validate_api_response(self, response: Any) -> tuple[bool, str]:
        if not isinstance(response, dict):
            return True, ""

        status = (
            str(response.get("STATUS") or response.get("status") or "").strip().upper()
        )
        code = str(response.get("CODE") or response.get("code") or "").strip()

        if status and status != "SUCCESS":
            message = (
                response.get("MESSAGE")
                or response.get("message")
                or _("IndiaMART API request failed")
            )
            return False, _("{0} (Status: {1}, Code: {2})").format(
                message, status, code or "N/A"
            )

        return True, ""

    def _append_log(
        self,
        request_type: str,
        endpoint: str,
        request_payload: str | None = None,
        response_payload: str | None = None,
        status: str = "Success",
        error_message: str | None = None,
    ):
        frappe.get_doc(
            {
                "doctype": "Indiamart API Log",
                "request_type": request_type,
                "endpoint": endpoint,
                "request_payload": request_payload,
                "response_payload": response_payload,
                "status": status,
                "error_message": error_message,
                "time": now_datetime(),
            }
        ).insert(ignore_permissions=True)

    def _get_or_create_customer(self, row: dict) -> tuple[str, bool]:
        customer_name = self._get_value(
            row,
            "SENDER_COMPANY",
            "COMPANY",
            "COMPANY_NAME",
            "COMPANYNAME",
            "SENDER_NAME",
            "NAME",
        )
        if not customer_name:
            customer_name = "Indiamart Customer"

        existing = frappe.db.get_value(
            "Customer", {"customer_name": customer_name}, "name"
        )
        if existing:
            return existing, False

        customer_group, territory = self._get_customer_defaults()

        customer = frappe.new_doc("Customer")
        customer.customer_name = customer_name
        customer.customer_type = "Company"
        customer.customer_group = "Default"
        customer.territory = territory
        customer.email_id = self._get_value(row, "SENDER_EMAIL", "EMAIL", "EMAIL_ID")
        customer.mobile_no = self._get_value(
            row, "SENDER_MOBILE", "MOBILE", "MOBILE_NO", "PHONE"
        )
        customer.insert(ignore_permissions=True)

        return customer.name, True

    def _get_or_create_address(self, row: dict, customer: str) -> tuple[str, bool]:
        address_line1 = (
            self._get_value(row, "SENDER_ADDRESS", "ADDRESS", "ADDRESS_LINE1")
            or "Not Available"
        )
        city = self._get_value(row, "SENDER_CITY", "CITY") or "Unknown"
        country = self._get_country(row)

        existing = frappe.db.get_value(
            "Address",
            {
                "address_title": customer,
                "address_line1": address_line1,
                "city": city,
                "country": country,
            },
            "name",
        )
        if existing:
            self._ensure_address_links(existing, "Customer", customer)
            return existing, False

        address = frappe.new_doc("Address")
        address.address_title = customer
        address.address_type = "Billing"
        address.address_line1 = address_line1
        address.city = city
        address.state = self._get_value(row, "SENDER_STATE", "STATE")
        address.country = country
        address.pincode = self._get_value(row, "SENDER_PINCODE", "PINCODE", "ZIP")
        address.email_id = self._get_value(row, "SENDER_EMAIL", "EMAIL", "EMAIL_ID")
        address.phone = self._get_value(
            row, "SENDER_MOBILE", "MOBILE", "MOBILE_NO", "PHONE"
        )
        address.append("links", {"link_doctype": "Customer", "link_name": customer})
        address.insert(ignore_permissions=True)

        return address.name, True

    def _get_or_create_lead(
        self, row: dict, customer: str | None = None
    ) -> tuple[str, bool]:
        company = self._get_company()
        email_raw = self._get_value(row, "SENDER_EMAIL", "EMAIL", "EMAIL_ID")
        mobile_raw = self._get_value(
            row, "SENDER_MOBILE", "MOBILE", "MOBILE_NO", "PHONE"
        )
        unique_query_id = self._normalize_text(self._get_value(row, "UNIQUE_QUERY_ID"))
        email = self._normalize_email(email_raw)
        mobile = self._normalize_phone(mobile_raw)

        # Deduplicate by UNIQUE_QUERY_ID first — each enquiry is a distinct lead
        if unique_query_id:
            existing = frappe.db.get_value(
                "Lead", {"indiamart_query_id": unique_query_id}, "name"
            )
            if existing:
                return existing, False

        # Fall back to contact + enquiry dedup when query id is absent.
        # Only when the query id is absent: with a query id, a new id is always a
        # new enquiry, even from a person who already has a Lead.
        existing = None
        if not unique_query_id and email:
            existing = frappe.db.get_value("Lead", {"email_id": email}, "name")
        if not unique_query_id and not existing and mobile:
            existing = frappe.db.get_value("Lead", {"mobile_no": mobile}, "name")
        if not unique_query_id and not existing and mobile:
            existing = frappe.db.get_value("Lead", {"phone": mobile}, "name")
        if not unique_query_id and not existing:
            enquiry_message = self._normalize_text(
                self._get_value(row, "QUERY_MESSAGE")
            )
            if enquiry_message and email:
                existing = frappe.db.get_value(
                    "Lead",
                    {"email_id": email, "enquiry_message": enquiry_message},
                    "name",
                )
            if not existing and enquiry_message and mobile:
                existing = frappe.db.get_value(
                    "Lead",
                    {"mobile_no": mobile, "enquiry_message": enquiry_message},
                    "name",
                )
        if existing:
            return existing, False

        lead = frappe.new_doc("Lead")
        full_name = self._get_value(row, "SENDER_NAME", "NAME")
        if full_name:
            lead.first_name = full_name
        else:
            # If customer is not created, use company name from IndiaMart data
            lead.company_name = customer or self._get_value(
                row, "SENDER_COMPANY", "COMPANY", "COMPANY_NAME", "COMPANYNAME"
            )

        # Set company_name field (can be customer name or company from IndiaMart)
        if customer:
            lead.company_name = customer
        elif not full_name:
            # If no customer and no full name, use company from IndiaMart
            lead.company_name = self._get_value(
                row, "SENDER_COMPANY", "COMPANY", "COMPANY_NAME", "COMPANYNAME"
            )

        if not lead.get("first_name") and not lead.get("company_name"):
            lead.first_name = "Indiamart Lead"

        territory = (self.get("default_territory") or "").strip()
        if territory:
            if frappe.db.exists("Territory", territory):
                lead.territory = territory
            else:
                frappe.log_error(
                    f"Default Territory {territory} not found; IndiaMART lead saved without territory.",
                    "Indiamart Territory Missing",
                )

        # ERPNext allows one Lead per email. A new enquiry (new query id) from an
        # email that already has a Lead must still be saved, so leave the email
        # off this Lead and note it in a comment; the Contact keeps the email.
        duplicate_email_lead = None
        if email:
            duplicate_email_lead = frappe.db.get_value(
                "Lead", {"email_id": email}, "name"
            )
        lead.email_id = None if duplicate_email_lead else (email or email_raw)
        lead.mobile_no = mobile or mobile_raw
        lead.phone = self._get_value(row, "PHONE", "SENDER_PHONE")
        lead.city = self._get_value(row, "SENDER_CITY", "CITY")
        lead.state = self._get_value(row, "SENDER_STATE", "STATE")
        lead.country = self._get_value(row, "SENDER_COUNTRY", "COUNTRY") or "India"
        lead.company = company
        lead.request_type = "Product Enquiry"
        lead.utm_source = "Indiamart"
        query_time = self._get_value(row, "QUERY_TIME")
        lead.creation_on = get_datetime(query_time) if query_time else now_datetime()
        # IndiaMart-specific custom fields
        lead.indiamart_query_id = unique_query_id
        lead.query_type = self._get_value(row, "QUERY_TYPE")
        lead.product_name = self._get_value(row, "QUERY_PRODUCT_NAME")
        lead.category = self._get_value(row, "QUERY_MCAT_NAME")
        lead.alternate_mobile = self._normalize_phone(
            self._get_value(row, "SENDER_MOBILE_ALT")
        ) or self._get_value(row, "SENDER_MOBILE_ALT")
        lead.enquiry_message = self._get_value(row, "QUERY_MESSAGE")

        lead.insert(ignore_permissions=True)

        if duplicate_email_lead:
            lead.add_comment(
                "Comment",
                f"Email {email} is already used on Lead {duplicate_email_lead}, "
                "so it is not set on this Lead. It is saved on the linked Contact.",
            )

        return lead.name, True

    def _ensure_lead_contact(self, row: dict, lead_name: str) -> str | None:
        """Save Name, Mobile and Email of the sender as a Contact linked to the Lead.

        Reuses a Contact already linked to the Lead (ERPNext may create one when
        the Lead is inserted) and fills in whatever is missing.
        """
        full_name = self._get_value(row, "SENDER_NAME", "NAME")
        email = self._normalize_email(
            self._get_value(row, "SENDER_EMAIL", "EMAIL", "EMAIL_ID")
        )
        mobile_raw = self._get_value(
            row, "SENDER_MOBILE", "MOBILE", "MOBILE_NO", "PHONE"
        )
        mobile = self._normalize_phone(mobile_raw) or mobile_raw
        company = self._get_value(
            row, "SENDER_COMPANY", "COMPANY", "COMPANY_NAME", "COMPANYNAME"
        )
        if not (full_name or email or mobile):
            return None

        existing = frappe.db.get_value(
            "Dynamic Link",
            {"link_doctype": "Lead", "link_name": lead_name, "parenttype": "Contact"},
            "parent",
        )
        if existing:
            contact = frappe.get_doc("Contact", existing)
        else:
            contact = frappe.new_doc("Contact")
            contact.append("links", {"link_doctype": "Lead", "link_name": lead_name})

        if not contact.get("first_name"):
            contact.first_name = full_name or company or "Indiamart Contact"
        if company and not contact.get("company_name"):
            contact.company_name = company
        if email and email not in [d.email_id for d in contact.get("email_ids")]:
            contact.append(
                "email_ids",
                {"email_id": email, "is_primary": 0 if contact.get("email_ids") else 1},
            )
        if mobile and mobile not in [d.phone for d in contact.get("phone_nos")]:
            has_primary = any(d.is_primary_mobile_no for d in contact.get("phone_nos"))
            contact.append(
                "phone_nos",
                {"phone": mobile, "is_primary_mobile_no": 0 if has_primary else 1},
            )

        contact.flags.ignore_permissions = True
        if existing:
            contact.save()
        else:
            contact.insert()
        return contact.name

    def _get_value(self, data: dict, *keys: str) -> str:
        if not isinstance(data, dict):
            return ""

        lower_key_map = {str(k).lower(): v for k, v in data.items()}
        for key in keys:
            value = data.get(key)
            if value is None:
                value = lower_key_map.get(key.lower())
            if value is None:
                continue

            value = str(value).strip()
            if value:
                return value

        return ""

    def _to_json(self, payload: Any) -> str:
        return json.dumps(payload, default=str)

    def _redact_sensitive_params(self, payload: dict[str, Any]) -> dict[str, Any]:
        redacted = dict(payload or {})
        if redacted.get("glusr_crm_key"):
            redacted["glusr_crm_key"] = "***REDACTED***"
        return redacted

    def _normalize_text(self, value: str) -> str:
        return (value or "").strip()

    def _normalize_email(self, value: str) -> str:
        return (value or "").strip().lower()

    def _normalize_phone(self, value: str) -> str:
        digits = re.sub(r"\D+", "", value or "")
        if len(digits) > 10 and digits.startswith("91"):
            digits = digits[-10:]
        return digits

    def _get_customer_defaults(self) -> tuple[str, str]:
        customer_group = frappe.db.get_single_value(
            "Selling Settings", "customer_group"
        ) or frappe.db.get_value("Customer Group", {"is_group": 0}, "name")
        territory = frappe.db.get_single_value(
            "Selling Settings", "territory"
        ) or frappe.db.get_value("Territory", {"is_group": 0}, "name")

        if not customer_group:
            frappe.throw(_("Set default Customer Group in Selling Settings"))
        if not territory:
            frappe.throw(_("Set default Territory in Selling Settings"))

        return customer_group, territory

    def _get_country(self, row: dict) -> str:
        country = self._get_value(row, "SENDER_COUNTRY", "COUNTRY")
        if country:
            return country

        country_iso = self._get_value(row, "SENDER_COUNTRY_ISO", "COUNTRY_ISO")
        if country_iso:
            resolved = frappe.db.get_value(
                "Country", {"code": country_iso.upper()}, "name"
            )
            if resolved:
                return resolved

        return "India"

    def _ensure_address_links(self, address_name: str, link_doctype: str, link_name: str):
        """Make sure `address_name` has a Dynamic Link row pointing at
        (link_doctype, link_name), e.g. ("Customer", "Acme Corp") or
        ("Lead", "CRM-LEAD-0001"). No-op if the link already exists.
        """
        address = frappe.get_doc("Address", address_name)
        existing_links = {(d.link_doctype, d.link_name) for d in address.links}

        if (link_doctype, link_name) not in existing_links:
            address.append(
                "links", {"link_doctype": link_doctype, "link_name": link_name}
            )
            address.save(ignore_permissions=True)

    def _get_company(self) -> str:
        company = (self.get("company") or "").strip()
        if company:
            return company

        company = (
            frappe.defaults.get_global_default("company")
            or frappe.db.get_single_value("Global Defaults", "default_company")
            or frappe.db.get_value("Company", {}, "name")
        )
        if not company:
            frappe.throw(_("Set Company in Indiamart Integration Settings"))

        return company


@frappe.whitelist()
def sync_indiamart_leads(
    start_time: str | None = None,
    end_time: str | None = None,
    create_records: int = 1,
    trigger_source: str = "Manual",
    use_date_only: int | None = None,
):
    settings = frappe.get_single("Indiamart Integration Settings")
    return settings.sync_indiamart_leads(
        start_time=start_time,
        end_time=end_time,
        create_records=create_records,
        trigger_source=trigger_source,
        use_date_only=use_date_only,
    )


def scheduled_sync_indiamart_leads():
    settings = frappe.get_single("Indiamart Integration Settings")
    if not cint(settings.get("enable")):
        return
    try:
        settings.sync_indiamart_leads(
            create_records=1,
            trigger_source="Auto",
            use_date_only=0,
        )
    except Exception:
        settings._append_log(
            request_type="Fetch CRM Leads (Auto)",
            endpoint=(settings.get("api_end_point") or "").strip(),
            status="Failed",
            error_message=frappe.get_traceback(),
        )
        frappe.db.commit()
