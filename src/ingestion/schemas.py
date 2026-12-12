"""Strict Pydantic v2 data contracts for Bronze retail ingestion."""

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class StrictRecord(BaseModel):
    """Base contract prohibiting undeclared columns."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class StoreRecord(StrictRecord):
    store_id: str = Field(min_length=3)
    store_code: str = Field(min_length=3)
    store_name: str = Field(min_length=3)
    channel: Literal["physical_store", "ecommerce", "distribution_center"]
    region: Literal["Sudeste", "Sul", "Nordeste", "Centro-Oeste", "Norte"]
    state: str = Field(min_length=2, max_length=2)
    city: str = Field(min_length=2)
    opened_date: date
    same_store_eligible: bool


class ProductCostHistoryRecord(StrictRecord):
    product_version_sk: str = Field(min_length=5)
    product_id: str = Field(min_length=4)
    sku_code: str = Field(min_length=4)
    product_name: str = Field(min_length=3)
    category: str = Field(min_length=3)
    abc_class: Literal["A", "B", "C"]
    list_price_brl: float = Field(gt=0)
    unit_cost_brl: float = Field(gt=0)
    effective_from: date
    effective_to: date | None = None
    is_current: bool

    @model_validator(mode="after")
    def _validate_dates_and_margin(self) -> "ProductCostHistoryRecord":
        if self.effective_to is not None and self.effective_to < self.effective_from:
            raise ValueError("effective_to cannot precede effective_from")
        if self.is_current and self.effective_to is not None:
            raise ValueError("current SCD2 row must have effective_to=None")
        if not self.is_current and self.effective_to is None:
            raise ValueError("expired SCD2 row must define effective_to")
        if self.unit_cost_brl >= self.list_price_brl:
            raise ValueError("unit_cost_brl must be lower than list_price_brl")
        return self


class OrderHeaderRecord(StrictRecord):
    order_id: str = Field(min_length=5)
    customer_id: str = Field(min_length=5)
    store_id: str = Field(min_length=3)
    channel: Literal["physical_store", "ecommerce"]
    order_status: Literal["delivered", "invoiced", "canceled", "returned"]
    order_timestamp: datetime
    order_date: date
    freight_brl: float = Field(ge=0)


class OrderItemRecord(StrictRecord):
    order_id: str = Field(min_length=5)
    order_item_seq: int = Field(ge=1)
    product_id: str = Field(min_length=4)
    quantity: int = Field(ge=1)
    gross_unit_price_brl: float = Field(gt=0)
    discount_brl: float = Field(ge=0)
    tax_rate: float = Field(ge=0, le=0.45)

    @model_validator(mode="after")
    def _validate_discount(self) -> "OrderItemRecord":
        gross_line = self.quantity * self.gross_unit_price_brl
        if self.discount_brl > gross_line * 0.5:
            raise ValueError("discount_brl cannot exceed 50% of gross line value")
        return self


class SupplierRecord(StrictRecord):
    supplier_id: str = Field(min_length=4)
    supplier_name: str = Field(min_length=3)
    category_specialty: str = Field(min_length=3)
    contract_lead_time_days: int = Field(ge=1, le=30)
    payment_terms_days: int = Field(ge=15, le=120)
    state: str = Field(min_length=2, max_length=2)


class SupplierDeliveryRecord(StrictRecord):
    delivery_id: str = Field(min_length=5)
    purchase_order_id: str = Field(min_length=5)
    supplier_id: str = Field(min_length=4)
    destination_store_id: str = Field(min_length=3)
    product_id: str = Field(min_length=4)
    po_date: date
    expected_delivery_date: date
    delivery_date: date
    ordered_qty: int = Field(ge=1)
    received_qty: int = Field(ge=1)
    unit_cost_brl: float = Field(gt=0)
    on_time_flag: bool
    in_full_flag: bool
    otif_flag: bool

    @model_validator(mode="after")
    def _validate_sell_in_otif(self) -> "SupplierDeliveryRecord":
        if self.expected_delivery_date < self.po_date:
            raise ValueError("expected_delivery_date cannot precede po_date")
        if self.delivery_date < self.po_date:
            raise ValueError("delivery_date cannot precede po_date")
        if self.received_qty > self.ordered_qty:
            raise ValueError("received_qty cannot exceed ordered_qty")
        if self.on_time_flag != (self.delivery_date <= self.expected_delivery_date):
            raise ValueError("on_time_flag mismatch with delivery vs expected date")
        if self.in_full_flag != (self.received_qty >= self.ordered_qty):
            raise ValueError("in_full_flag mismatch with received vs ordered qty")
        if self.otif_flag != (self.on_time_flag and self.in_full_flag):
            raise ValueError("otif_flag must equal on_time_flag AND in_full_flag")
        return self


class InventoryDailySnapshotRecord(StrictRecord):
    snapshot_date: date
    store_id: str = Field(min_length=3)
    product_id: str = Field(min_length=4)
    system_stock_qty: int = Field(ge=0)
    avg_daily_sales_qty: float = Field(ge=0)
    days_since_last_sale: int = Field(ge=0)
    stockout_flag: bool
    overstock_flag: bool
    phantom_inventory_flag: bool
