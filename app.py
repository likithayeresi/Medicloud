"""
Cloud-Based Medical Inventory Management and Automated Stock Monitoring System
Backend Application (Flask + AWS DynamoDB via Boto3)

Deployment notes (Amazon EC2 + IAM Role + DynamoDB):
- Attach an IAM Role to the EC2 instance with permissions for Amazon DynamoDB
  (dynamodb:DescribeTable, dynamodb:CreateTable, dynamodb:Scan,
   dynamodb:GetItem, dynamodb:PutItem, dynamodb:UpdateItem, dynamodb:DeleteItem)
  on the "MedicalInventory" table.
- Do NOT hardcode AWS access keys or secret keys; Boto3 automatically uses the
  EC2 instance IAM role credentials.
- Configure optional environment variables:
    AWS_REGION        (default: us-east-1)
    DYNAMODB_TABLE    (default: MedicalInventory)
    STORAGE_MODE      (auto | dynamodb | memory; default: auto)
    AUTO_CREATE_TABLE (true | false; default: true)
    NEAR_EXPIRY_DAYS  (default: 30)
    PORT              (default: 5000)
"""

import csv
import io
import os
import threading
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation

import boto3
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError, NoCredentialsError
from flask import Flask, Response, jsonify, request, send_from_directory

# ---------------------------------------------------------------------------
# Configuration (via environment variables — no hardcoded AWS credentials)
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

AWS_REGION = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
DYNAMODB_TABLE = os.environ.get("DYNAMODB_TABLE", "MedicalInventory")
DYNAMODB_ENDPOINT_URL = os.environ.get("DYNAMODB_ENDPOINT_URL") or None
AUTO_CREATE_TABLE = os.environ.get("AUTO_CREATE_TABLE", "true").strip().lower() in ("1", "true", "yes")
STORAGE_MODE = os.environ.get("STORAGE_MODE", "auto").strip().lower()
NEAR_EXPIRY_DAYS = max(1, int(os.environ.get("NEAR_EXPIRY_DAYS", "30")))
PORT = int(os.environ.get("PORT", "5000"))
FLASK_DEBUG = os.environ.get("FLASK_DEBUG", "false").strip().lower() in ("1", "true", "yes")

app = Flask(__name__)


# ---------------------------------------------------------------------------
# Data Conversion, Validation, and Monitoring Helpers
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_non_negative_int(value, field_name: str) -> int:
    """Parse and validate a non-negative integer field."""
    if value is None or value == "":
        raise ValueError(f"{field_name} is required.")
    try:
        if isinstance(value, bool):
            raise ValueError()
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be a whole number.") from exc
    if parsed < 0:
        raise ValueError(f"{field_name} cannot be negative.")
    return parsed


def parse_non_negative_price(value, field_name: str = "Purchase price") -> float:
    """Parse and validate a non-negative monetary price."""
    if value is None or value == "":
        raise ValueError(f"{field_name} is required.")
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field_name} must be a valid number.") from exc
    if dec < 0:
        raise ValueError(f"{field_name} cannot be negative.")
    return float(round(dec, 2))


def parse_iso_date(value: str, field_name: str = "Expiry date") -> str:
    """Validate YYYY-MM-DD date string and return normalized ISO date."""
    if not value or not isinstance(value, str):
        raise ValueError(f"{field_name} is required (YYYY-MM-DD).")
    cleaned = value.strip()
    try:
        parsed = date.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"{field_name} must be in YYYY-MM-DD format.") from exc
    return parsed.isoformat()


def validate_medicine_payload(payload: dict, existing_id: str | None = None) -> dict:
    """Validate incoming JSON payload for creating or updating a medicine."""
    if not isinstance(payload, dict):
        raise ValueError("Invalid JSON request body.")

    raw_id = existing_id if existing_id is not None else payload.get("medicine_id", "")
    medicine_id = str(raw_id or "").strip()
    if not medicine_id:
        medicine_id = f"MED-{uuid.uuid4().hex[:6].upper()}"

    name = str(payload.get("name", "")).strip()
    if not name:
        raise ValueError("Medicine name is required.")

    category = str(payload.get("category", "")).strip()
    if not category:
        raise ValueError("Category is required.")

    batch_number = str(payload.get("batch_number", "")).strip()
    if not batch_number:
        raise ValueError("Batch number is required.")

    supplier = str(payload.get("supplier", "")).strip()
    if not supplier:
        raise ValueError("Supplier is required.")

    quantity = parse_non_negative_int(payload.get("quantity"), "Quantity")
    raw_threshold = payload.get("min_threshold", 10)
    if raw_threshold is None or raw_threshold == "":
        raw_threshold = 10
    min_threshold = parse_non_negative_int(raw_threshold, "Minimum stock threshold")
    purchase_price = parse_non_negative_price(payload.get("purchase_price"), "Purchase price")
    expiry_date = parse_iso_date(payload.get("expiry_date"), "Expiry date")

    return {
        "medicine_id": medicine_id,
        "name": name,
        "category": category,
        "batch_number": batch_number,
        "quantity": quantity,
        "min_threshold": min_threshold,
        "supplier": supplier,
        "purchase_price": purchase_price,
        "expiry_date": expiry_date,
    }


def enrich_medicine_status(record: dict, today: date | None = None) -> dict:
    """Compute stock monitoring and expiry monitoring status for a medicine."""
    ref_date = today or date.today()
    qty = int(record.get("quantity", 0))
    threshold = int(record.get("min_threshold", 10))
    price = float(record.get("purchase_price", 0.0))

    # Automated stock monitoring
    if qty == 0:
        stock_status = "OUT OF STOCK"
    elif qty < threshold:
        stock_status = "LOW STOCK"
    else:
        stock_status = "NORMAL STOCK"

    # Expiry date monitoring
    expiry_str = str(record.get("expiry_date", ""))
    try:
        expiry_dt = date.fromisoformat(expiry_str)
        days_until_expiry = (expiry_dt - ref_date).days
    except ValueError:
        days_until_expiry = 0

    if days_until_expiry < 0:
        expiry_status = "EXPIRED"
    elif days_until_expiry <= NEAR_EXPIRY_DAYS:
        expiry_status = "NEAR EXPIRY"
    else:
        expiry_status = "VALID"

    enriched = dict(record)
    enriched["quantity"] = qty
    enriched["min_threshold"] = threshold
    enriched["purchase_price"] = round(price, 2)
    enriched["stock_status"] = stock_status
    enriched["expiry_status"] = expiry_status
    enriched["days_until_expiry"] = days_until_expiry
    enriched["stock_value"] = round(qty * price, 2)
    return enriched


def compute_dashboard_stats(medicines: list[dict]) -> dict:
    """Aggregate dashboard metrics from enriched medicine records."""
    total_medicines = len(medicines)
    total_stock = sum(m["quantity"] for m in medicines)
    low_stock_count = sum(1 for m in medicines if m["stock_status"] == "LOW STOCK")
    out_of_stock_count = sum(1 for m in medicines if m["stock_status"] == "OUT OF STOCK")
    expired_count = sum(1 for m in medicines if m["expiry_status"] == "EXPIRED")
    near_expiry_count = sum(1 for m in medicines if m["expiry_status"] == "NEAR EXPIRY")
    normal_stock_count = sum(1 for m in medicines if m["stock_status"] == "NORMAL STOCK")
    total_value = round(sum(m["stock_value"] for m in medicines), 2)
    categories = sorted({m["category"] for m in medicines if m.get("category")})

    return {
        "total_medicines": total_medicines,
        "total_stock": total_stock,
        "low_stock_count": low_stock_count,
        "out_of_stock_count": out_of_stock_count,
        "normal_stock_count": normal_stock_count,
        "expired_count": expired_count,
        "near_expiry_count": near_expiry_count,
        "total_inventory_value": total_value,
        "category_count": len(categories),
        "categories": categories,
    }


def _to_dynamodb_item(record: dict) -> dict:
    """Convert Python native floats to Decimal for DynamoDB compatibility."""
    item = dict(record)
    item["quantity"] = int(item["quantity"])
    item["min_threshold"] = int(item["min_threshold"])
    item["purchase_price"] = Decimal(f"{float(item['purchase_price']):.2f}")
    return item


def _from_dynamodb_item(item: dict) -> dict:
    """Convert DynamoDB Decimal attributes back into JSON-safe Python primitives."""
    converted = {}
    for key, val in item.items():
        if isinstance(val, Decimal):
            if key in ("quantity", "min_threshold"):
                converted[key] = int(val)
            else:
                converted[key] = float(val)
        else:
            converted[key] = val
    return converted


# ---------------------------------------------------------------------------
# Storage Layer: AWS DynamoDB (via EC2 IAM Role) with Optional Memory Fallback
# ---------------------------------------------------------------------------
class InventoryStore:
    """Manages persistence in Amazon DynamoDB or local in-memory mode."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._memory_db: dict[str, dict] = {}
        self.backend_mode = "dynamodb"
        self.status_message = f"Connected to Amazon DynamoDB table '{DYNAMODB_TABLE}'"
        self._table = None

        if STORAGE_MODE == "memory":
            self.backend_mode = "memory"
            self.status_message = "Running in local in-memory mode (STORAGE_MODE=memory)"
            return

        try:
            self._init_dynamodb()
        except (NoCredentialsError, EndpointConnectionError, ClientError, BotoCoreError) as exc:
            if STORAGE_MODE == "dynamodb":
                raise RuntimeError(
                    f"Failed to connect to AWS DynamoDB table '{DYNAMODB_TABLE}' "
                    f"in region '{AWS_REGION}': {exc}"
                ) from exc
            # In 'auto' mode, fall back gracefully to in-memory storage when AWS
            # credentials or endpoint are not available on a local machine.
            self.backend_mode = "memory"
            self.status_message = (
                f"Local in-memory demo mode (AWS DynamoDB unavailable: {exc.__class__.__name__})"
            )
            app.logger.warning("Falling back to in-memory store: %s", exc)

    def _init_dynamodb(self) -> None:
        """Initialize Boto3 DynamoDB resource using IAM role / default AWS chain."""
        resource_kwargs = {"region_name": AWS_REGION}
        if DYNAMODB_ENDPOINT_URL:
            resource_kwargs["endpoint_url"] = DYNAMODB_ENDPOINT_URL

        dynamodb = boto3.resource("dynamodb", **resource_kwargs)
        table = dynamodb.Table(DYNAMODB_TABLE)

        try:
            table.load()
        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code", "")
            if error_code == "ResourceNotFoundException" and AUTO_CREATE_TABLE:
                app.logger.info("Creating DynamoDB table '%s'...", DYNAMODB_TABLE)
                table = dynamodb.create_table(
                    TableName=DYNAMODB_TABLE,
                    KeySchema=[{"AttributeName": "medicine_id", "KeyType": "HASH"}],
                    AttributeDefinitions=[{"AttributeName": "medicine_id", "AttributeType": "S"}],
                    BillingMode="PAY_PER_REQUEST",
                )
                table.wait_until_exists()
            else:
                raise

        self._table = table

    def list_all(self) -> list[dict]:
        """Return all raw medicine records."""
        if self.backend_mode == "memory":
            with self._lock:
                items = [dict(v) for v in self._memory_db.values()]
            return sorted(items, key=lambda x: x.get("name", "").lower())

        items = []
        scan_kwargs = {}
        while True:
            response = self._table.scan(**scan_kwargs)
            for raw in response.get("Items", []):
                items.append(_from_dynamodb_item(raw))
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        return sorted(items, key=lambda x: x.get("name", "").lower())

    def get(self, medicine_id: str) -> dict | None:
        """Fetch a single medicine record by partition key medicine_id."""
        if self.backend_mode == "memory":
            with self._lock:
                rec = self._memory_db.get(medicine_id)
                return dict(rec) if rec else None

        response = self._table.get_item(Key={"medicine_id": medicine_id})
        item = response.get("Item")
        return _from_dynamodb_item(item) if item else None

    def create(self, record: dict) -> dict:
        """Insert a new medicine record; raises ValueError on duplicate ID."""
        now = utc_now_iso()
        new_rec = dict(record)
        new_rec["created_at"] = now
        new_rec["updated_at"] = now

        if self.backend_mode == "memory":
            with self._lock:
                if new_rec["medicine_id"] in self._memory_db:
                    raise FileExistsError(f"Medicine ID '{new_rec['medicine_id']}' already exists.")
                self._memory_db[new_rec["medicine_id"]] = dict(new_rec)
            return new_rec

        try:
            self._table.put_item(
                Item=_to_dynamodb_item(new_rec),
                ConditionExpression="attribute_not_exists(medicine_id)",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise FileExistsError(f"Medicine ID '{new_rec['medicine_id']}' already exists.") from exc
            raise
        return new_rec

    def update(self, medicine_id: str, record: dict) -> dict:
        """Update an existing medicine record; raises KeyError if missing."""
        existing = self.get(medicine_id)
        if not existing:
            raise KeyError(f"Medicine '{medicine_id}' not found.")

        updated = dict(record)
        updated["medicine_id"] = medicine_id
        updated["created_at"] = existing.get("created_at", utc_now_iso())
        updated["updated_at"] = utc_now_iso()

        if self.backend_mode == "memory":
            with self._lock:
                self._memory_db[medicine_id] = dict(updated)
            return updated

        try:
            self._table.put_item(
                Item=_to_dynamodb_item(updated),
                ConditionExpression="attribute_exists(medicine_id)",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise KeyError(f"Medicine '{medicine_id}' not found.") from exc
            raise
        return updated

    def adjust_stock(self, medicine_id: str, new_quantity: int) -> dict:
        """Update only the quantity and updated_at timestamp of a medicine."""
        if new_quantity < 0:
            raise ValueError("Quantity cannot be negative.")
        now = utc_now_iso()

        if self.backend_mode == "memory":
            with self._lock:
                if medicine_id not in self._memory_db:
                    raise KeyError(f"Medicine '{medicine_id}' not found.")
                self._memory_db[medicine_id]["quantity"] = int(new_quantity)
                self._memory_db[medicine_id]["updated_at"] = now
                return dict(self._memory_db[medicine_id])

        try:
            response = self._table.update_item(
                Key={"medicine_id": medicine_id},
                UpdateExpression="SET #q = :q, #u = :u",
                ConditionExpression="attribute_exists(medicine_id)",
                ExpressionAttributeNames={"#q": "quantity", "#u": "updated_at"},
                ExpressionAttributeValues={":q": int(new_quantity), ":u": now},
                ReturnValues="ALL_NEW",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise KeyError(f"Medicine '{medicine_id}' not found.") from exc
            raise
        return _from_dynamodb_item(response["Attributes"])

    def delete(self, medicine_id: str) -> None:
        """Delete a medicine record by medicine_id."""
        if self.backend_mode == "memory":
            with self._lock:
                if medicine_id not in self._memory_db:
                    raise KeyError(f"Medicine '{medicine_id}' not found.")
                del self._memory_db[medicine_id]
            return

        try:
            self._table.delete_item(
                Key={"medicine_id": medicine_id},
                ConditionExpression="attribute_exists(medicine_id)",
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise KeyError(f"Medicine '{medicine_id}' not found.") from exc
            raise


store = InventoryStore()


def get_enriched_inventory() -> list[dict]:
    """Retrieve all medicines from storage and enrich with live monitoring status."""
    today = date.today()
    return [enrich_medicine_status(item, today=today) for item in store.list_all()]


def filter_medicines(
    medicines: list[dict],
    search: str = "",
    category: str = "",
    stock_status: str = "",
    expiry_status: str = "",
) -> list[dict]:
    """Apply search and status/category filters to medicine list."""
    search_q = search.strip().lower()
    cat_q = category.strip().lower()
    stock_q = stock_status.strip().upper()
    expiry_q = expiry_status.strip().upper()

    results = []
    for med in medicines:
        if search_q:
            haystack = " ".join(
                [
                    str(med.get("name", "")),
                    str(med.get("medicine_id", "")),
                    str(med.get("batch_number", "")),
                    str(med.get("supplier", "")),
                ]
            ).lower()
            if search_q not in haystack:
                continue
        if cat_q and cat_q != "all" and med.get("category", "").lower() != cat_q:
            continue
        if stock_q and stock_q != "ALL" and med.get("stock_status", "") != stock_q:
            continue
        if expiry_q and expiry_q != "ALL" and med.get("expiry_status", "") != expiry_q:
            continue
        results.append(med)
    return results


# ---------------------------------------------------------------------------
# Routes: Frontend & Health
# ---------------------------------------------------------------------------
@app.route("/", methods=["GET"])
def serve_index():
    """Serve the single-file frontend directly without a templates folder."""
    return send_from_directory(BASE_DIR, "index.html")


@app.route("/api/health", methods=["GET"])
def health_check():
    """Return service and storage connectivity metadata."""
    return jsonify(
        {
            "status": "ok",
            "storage_mode": store.backend_mode,
            "storage_message": store.status_message,
            "table_name": DYNAMODB_TABLE,
            "aws_region": AWS_REGION,
            "near_expiry_days": NEAR_EXPIRY_DAYS,
            "server_date": date.today().isoformat(),
        }
    )


# ---------------------------------------------------------------------------
# Routes: Dashboard & Monitoring
# ---------------------------------------------------------------------------
@app.route("/api/dashboard", methods=["GET"])
def get_dashboard():
    """Return dashboard statistics and automated stock/expiry alert lists."""
    try:
        medicines = get_enriched_inventory()
        stats = compute_dashboard_stats(medicines)
        return jsonify(
            {
                "stats": stats,
                "alerts": {
                    "out_of_stock": [m for m in medicines if m["stock_status"] == "OUT OF STOCK"],
                    "low_stock": [m for m in medicines if m["stock_status"] == "LOW STOCK"],
                    "expired": sorted(
                        [m for m in medicines if m["expiry_status"] == "EXPIRED"],
                        key=lambda x: x["days_until_expiry"],
                    ),
                    "near_expiry": sorted(
                        [m for m in medicines if m["expiry_status"] == "NEAR EXPIRY"],
                        key=lambda x: x["days_until_expiry"],
                    ),
                },
                "storage": {
                    "mode": store.backend_mode,
                    "message": store.status_message,
                    "table": DYNAMODB_TABLE,
                    "region": AWS_REGION,
                    "server_date": date.today().isoformat(),
                },
            }
        )
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


# ---------------------------------------------------------------------------
# Routes: Medicine CRUD & Stock Updates
# ---------------------------------------------------------------------------
@app.route("/api/medicines", methods=["GET"])
def list_medicines():
    """List all medicines with optional search, category, and status filtering."""
    try:
        all_medicines = get_enriched_inventory()
        filtered = filter_medicines(
            all_medicines,
            search=request.args.get("search", ""),
            category=request.args.get("category", ""),
            stock_status=request.args.get("stock_status", ""),
            expiry_status=request.args.get("expiry_status", ""),
        )
        return jsonify(
            {
                "medicines": filtered,
                "stats": compute_dashboard_stats(all_medicines),
            }
        )
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/medicines/<medicine_id>", methods=["GET"])
def get_medicine(medicine_id: str):
    """Get details for a single medicine."""
    try:
        rec = store.get(medicine_id)
        if not rec:
            return jsonify({"error": f"Medicine '{medicine_id}' not found."}), 404
        return jsonify({"medicine": enrich_medicine_status(rec)})
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/medicines", methods=["POST"])
def create_medicine():
    """Create a new medicine record."""
    try:
        payload = request.get_json(silent=True)
        record = validate_medicine_payload(payload)
        created = store.create(record)
        all_medicines = get_enriched_inventory()
        return (
            jsonify(
                {
                    "message": f"Medicine '{created['name']}' added successfully.",
                    "medicine": enrich_medicine_status(created),
                    "stats": compute_dashboard_stats(all_medicines),
                }
            ),
            201,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except FileExistsError as exc:
        return jsonify({"error": str(exc)}), 409
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/medicines/<medicine_id>", methods=["PUT"])
def update_medicine(medicine_id: str):
    """Update an existing medicine record."""
    try:
        payload = request.get_json(silent=True)
        record = validate_medicine_payload(payload, existing_id=medicine_id)
        updated = store.update(medicine_id, record)
        all_medicines = get_enriched_inventory()
        return jsonify(
            {
                "message": f"Medicine '{updated['name']}' updated successfully.",
                "medicine": enrich_medicine_status(updated),
                "stats": compute_dashboard_stats(all_medicines),
            }
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/medicines/<medicine_id>/stock", methods=["PATCH"])
def update_medicine_stock(medicine_id: str):
    """Quickly adjust stock quantity via either 'quantity' or 'delta'."""
    try:
        payload = request.get_json(silent=True) or {}
        current = store.get(medicine_id)
        if not current:
            return jsonify({"error": f"Medicine '{medicine_id}' not found."}), 404

        if "quantity" in payload:
            new_qty = parse_non_negative_int(payload.get("quantity"), "Quantity")
        elif "delta" in payload:
            try:
                delta = int(payload.get("delta"))
            except (TypeError, ValueError) as exc:
                raise ValueError("Stock delta must be an integer.") from exc
            new_qty = max(0, int(current.get("quantity", 0)) + delta)
        else:
            raise ValueError("Provide either 'quantity' or 'delta'.")

        updated = store.adjust_stock(medicine_id, new_qty)
        all_medicines = get_enriched_inventory()
        return jsonify(
            {
                "message": f"Stock updated for '{updated['name']}' ({new_qty} units).",
                "medicine": enrich_medicine_status(updated),
                "stats": compute_dashboard_stats(all_medicines),
            }
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/medicines/<medicine_id>", methods=["DELETE"])
def delete_medicine(medicine_id: str):
    """Delete a medicine record."""
    try:
        store.delete(medicine_id)
        all_medicines = get_enriched_inventory()
        return jsonify(
            {
                "message": f"Medicine '{medicine_id}' deleted successfully.",
                "stats": compute_dashboard_stats(all_medicines),
            }
        )
    except KeyError as exc:
        return jsonify({"error": str(exc)}), 404
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


# ---------------------------------------------------------------------------
# Routes: Inventory Reports & In-Memory CSV Download
# ---------------------------------------------------------------------------
def _select_report_rows(medicines: list[dict], report_type: str) -> list[dict]:
    """Return subset of medicines for a given report type."""
    rtype = (report_type or "all").strip().lower()
    if rtype == "low_stock":
        return [m for m in medicines if m["stock_status"] in ("LOW STOCK", "OUT OF STOCK")]
    if rtype == "out_of_stock":
        return [m for m in medicines if m["stock_status"] == "OUT OF STOCK"]
    if rtype == "expired":
        return [m for m in medicines if m["expiry_status"] == "EXPIRED"]
    if rtype == "near_expiry":
        return [m for m in medicines if m["expiry_status"] == "NEAR EXPIRY"]
    return medicines


@app.route("/api/reports", methods=["GET"])
def get_reports():
    """Return structured inventory report lists."""
    try:
        medicines = get_enriched_inventory()
        return jsonify(
            {
                "stats": compute_dashboard_stats(medicines),
                "reports": {
                    "all": medicines,
                    "low_stock": _select_report_rows(medicines, "low_stock"),
                    "expired": _select_report_rows(medicines, "expired"),
                    "near_expiry": _select_report_rows(medicines, "near_expiry"),
                },
            }
        )
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/reports/export", methods=["GET"])
def export_reports_csv():
    """Stream inventory data as CSV directly from memory (no temp files created)."""
    try:
        report_type = request.args.get("type", "all").strip().lower()
        if report_type not in ("all", "low_stock", "out_of_stock", "expired", "near_expiry"):
            report_type = "all"

        medicines = get_enriched_inventory()
        rows = _select_report_rows(medicines, report_type)

        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(
            [
                "Medicine ID",
                "Name",
                "Category",
                "Batch Number",
                "Quantity",
                "Min Threshold",
                "Stock Status",
                "Supplier",
                "Purchase Price",
                "Stock Value",
                "Expiry Date",
                "Days Until Expiry",
                "Expiry Status",
            ]
        )
        for med in rows:
            writer.writerow(
                [
                    med["medicine_id"],
                    med["name"],
                    med["category"],
                    med["batch_number"],
                    med["quantity"],
                    med["min_threshold"],
                    med["stock_status"],
                    med["supplier"],
                    f"{med['purchase_price']:.2f}",
                    f"{med['stock_value']:.2f}",
                    med["expiry_date"],
                    med["days_until_expiry"],
                    med["expiry_status"],
                ]
            )

        filename = f"medical_inventory_{report_type}_{date.today().isoformat()}.csv"
        return Response(
            output.getvalue(),
            mimetype="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


@app.route("/api/seed", methods=["POST"])
def seed_sample_medicines():
    """Populate realistic sample medicines covering all stock and expiry states."""
    from datetime import timedelta

    today = date.today()
    samples = [
        {
            "medicine_id": "MED-1001",
            "name": "Paracetamol 500mg",
            "category": "Analgesic",
            "batch_number": "PCM-2026A",
            "quantity": 180,
            "min_threshold": 40,
            "supplier": "MedCore Pharma",
            "purchase_price": 2.40,
            "expiry_date": (today + timedelta(days=240)).isoformat(),
        },
        {
            "medicine_id": "MED-1002",
            "name": "Amoxicillin 250mg",
            "category": "Antibiotic",
            "batch_number": "AMX-884B",
            "quantity": 12,
            "min_threshold": 30,
            "supplier": "BioHealth Labs",
            "purchase_price": 6.80,
            "expiry_date": (today + timedelta(days=150)).isoformat(),
        },
        {
            "medicine_id": "MED-1003",
            "name": "Insulin Glargine 100U/mL",
            "category": "Diabetes",
            "batch_number": "INS-410C",
            "quantity": 0,
            "min_threshold": 15,
            "supplier": "NovoCare Distributors",
            "purchase_price": 34.50,
            "expiry_date": (today + timedelta(days=95)).isoformat(),
        },
        {
            "medicine_id": "MED-1004",
            "name": "Azithromycin 500mg",
            "category": "Antibiotic",
            "batch_number": "AZM-192D",
            "quantity": 45,
            "min_threshold": 20,
            "supplier": "Apex Medical Supplies",
            "purchase_price": 9.25,
            "expiry_date": (today + timedelta(days=14)).isoformat(),
        },
        {
            "medicine_id": "MED-1005",
            "name": "Ceftriaxone Injection 1g",
            "category": "Antibiotic",
            "batch_number": "CEF-771E",
            "quantity": 18,
            "min_threshold": 20,
            "supplier": "GlobalCare Pharma",
            "purchase_price": 12.90,
            "expiry_date": (today - timedelta(days=10)).isoformat(),
        },
        {
            "medicine_id": "MED-1006",
            "name": "Atorvastatin 20mg",
            "category": "Cardiovascular",
            "batch_number": "ATR-530F",
            "quantity": 95,
            "min_threshold": 25,
            "supplier": "MedCore Pharma",
            "purchase_price": 5.60,
            "expiry_date": (today + timedelta(days=21)).isoformat(),
        },
        {
            "medicine_id": "MED-1007",
            "name": "Salbutamol Inhaler 100mcg",
            "category": "Respiratory",
            "batch_number": "SLB-309G",
            "quantity": 64,
            "min_threshold": 20,
            "supplier": "AeroMed Therapeutics",
            "purchase_price": 8.40,
            "expiry_date": (today + timedelta(days=365)).isoformat(),
        },
        {
            "medicine_id": "MED-1008",
            "name": "Omeprazole 20mg Capsules",
            "category": "Gastrointestinal",
            "batch_number": "OMP-114H",
            "quantity": 8,
            "min_threshold": 25,
            "supplier": "BioHealth Labs",
            "purchase_price": 4.10,
            "expiry_date": (today - timedelta(days=3)).isoformat(),
        },
    ]

    inserted = 0
    try:
        for sample in samples:
            try:
                store.create(sample)
                inserted += 1
            except FileExistsError:
                continue
        all_medicines = get_enriched_inventory()
        return jsonify(
            {
                "message": f"Loaded {inserted} sample medicine(s).",
                "inserted": inserted,
                "stats": compute_dashboard_stats(all_medicines),
            }
        )
    except (BotoCoreError, ClientError) as exc:
        return jsonify({"error": f"AWS DynamoDB error: {exc}"}), 500


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, debug=FLASK_DEBUG)
