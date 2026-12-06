from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import random
import uuid

CATALOG = [
    {"sku": "LAP-101", "product": "Ultrabook 14", "category": "Laptops", "price": 950.00},
    {"sku": "PHN-204", "product": "Pro Smartphone", "category": "Smartphones", "price": 799.00},
    {"sku": "AUD-309", "product": "Noise-Canceling Headphones", "category": "Audio", "price": 199.00},
    {"sku": "MON-412", "product": "27-inch 4K Monitor", "category": "Displays", "price": 420.00},
    {"sku": "KEY-515", "product": "Mechanical Keyboard", "category": "Accessories", "price": 129.00},
]

PAYMENT_METHODS = ["card", "mobile_wallet", "bank_transfer"]
CHANNELS = ["web", "mobile_app"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class OrderEvent:
    event_id: str
    event_type: str
    event_timestamp: str
    order_id: str
    customer_id: str
    sku: str
    product_name: str
    category: str
    quantity: int
    unit_price: float
    total_amount: float
    currency: str
    channel: str
    order_status: str

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class PaymentEvent:
    event_id: str
    event_type: str
    event_timestamp: str
    payment_id: str
    order_id: str
    customer_id: str
    amount: float
    currency: str
    payment_method: str
    payment_status: str

    def to_dict(self) -> dict:
        return asdict(self)


def generate_order_and_payment(
    rng: random.Random,
    currency: str = "USD",
) -> tuple[OrderEvent, PaymentEvent]:
    item = rng.choice(CATALOG)
    quantity = rng.randint(1, 3)
    total_amount = round(item["price"] * quantity, 2)
    now_ts = utc_now_iso()

    order_id = f"ord_{uuid.uuid4().hex[:12]}"
    customer_id = f"cust_{rng.randint(1000, 9999)}"

    order = OrderEvent(
        event_id=f"evt_{uuid.uuid4().hex}",
        event_type="order.created",
        event_timestamp=now_ts,
        order_id=order_id,
        customer_id=customer_id,
        sku=item["sku"],
        product_name=item["product"],
        category=item["category"],
        quantity=quantity,
        unit_price=item["price"],
        total_amount=total_amount,
        currency=currency,
        channel=rng.choice(CHANNELS),
        order_status="CREATED",
    )

    payment_succeeded = rng.random() < 0.92
    payment = PaymentEvent(
        event_id=f"evt_{uuid.uuid4().hex}",
        event_type="payment.settled" if payment_succeeded else "payment.failed",
        event_timestamp=now_ts,
        payment_id=f"pay_{uuid.uuid4().hex[:12]}",
        order_id=order_id,
        customer_id=customer_id,
        amount=total_amount,
        currency=currency,
        payment_method=rng.choice(PAYMENT_METHODS),
        payment_status="SUCCEEDED" if payment_succeeded else "FAILED",
    )

    return order, payment
