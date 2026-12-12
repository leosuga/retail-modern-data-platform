"""Deterministic omnichannel retail data generator (Olist-compatible + physical ops)."""

from __future__ import annotations

import csv
import hashlib
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

from pydantic import BaseModel

from src.ingestion.schemas import (
    InventoryDailySnapshotRecord,
    OrderHeaderRecord,
    OrderItemRecord,
    ProductCostHistoryRecord,
    StoreRecord,
    SupplierDeliveryRecord,
    SupplierRecord,
)

REGIONS_BY_STATE: dict[str, tuple[str, list[str]]] = {
    "SP": ("Sudeste", ["São Paulo", "Campinas", "Santos", "Ribeirão Preto"]),
    "RJ": ("Sudeste", ["Rio de Janeiro", "Niterói"]),
    "MG": ("Sudeste", ["Belo Horizonte", "Uberlândia"]),
    "PR": ("Sul", ["Curitiba", "Londrina"]),
    "RS": ("Sul", ["Porto Alegre", "Caxias do Sul"]),
    "SC": ("Sul", ["Florianópolis", "Joinville"]),
    "BA": ("Nordeste", ["Salvador", "Feira de Santana"]),
    "PE": ("Nordeste", ["Recife", "Caruaru"]),
    "CE": ("Nordeste", ["Fortaleza"]),
    "GO": ("Centro-Oeste", ["Goiânia"]),
    "DF": ("Centro-Oeste", ["Brasília"]),
    "AM": ("Norte", ["Manaus"]),
}

TAX_BY_STATE: dict[str, float] = {
    "SP": 0.18,
    "RJ": 0.20,
    "MG": 0.18,
    "PR": 0.19,
    "RS": 0.17,
    "SC": 0.17,
    "BA": 0.19,
    "PE": 0.18,
    "CE": 0.18,
    "GO": 0.17,
    "DF": 0.18,
    "AM": 0.18,
}

CATEGORIES: list[tuple[str, tuple[float, float], tuple[float, float]]] = [
    ("Eletrônicos", (220.0, 1400.0), (0.58, 0.70)),
    ("Casa & Cozinha", (75.0, 420.0), (0.48, 0.62)),
    ("Moda & Acessórios", (65.0, 290.0), (0.36, 0.48)),
    ("Beleza & Perfumaria", (45.0, 240.0), (0.35, 0.46)),
    ("Esporte & Lazer", (90.0, 520.0), (0.46, 0.58)),
    ("Alimentos & Bebidas", (22.0, 110.0), (0.62, 0.74)),
]


@dataclass(frozen=True)
class GenerationSummary:
    bronze_dir: Path
    source_mode: str
    stores_count: int
    suppliers_count: int
    product_versions_count: int
    orders_count: int
    order_items_count: int
    deliveries_count: int
    inventory_snapshots_count: int
    parquet_exported: bool


def _load_olist_product_seeds(raw_olist_dir: Path, limit: int = 60) -> list[tuple[str, str]]:
    """Read real Olist product IDs and categories if CSVs are downloaded locally."""
    products_csv = raw_olist_dir / "olist_products_dataset.csv"
    if not products_csv.exists():
        return []
    seeds: list[tuple[str, str]] = []
    with products_csv.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            pid = (row.get("product_id") or "").strip()
            cat = (row.get("product_category_name") or "").strip()
            if pid and cat:
                seeds.append((pid[:12], cat.replace("_", " ").title()))
            if len(seeds) >= limit:
                break
    return seeds


def _write_csv(path: Path, rows: list[BaseModel]) -> None:
    if not rows:
        return
    fieldnames = list(type(rows[0]).model_fields.keys())
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row.model_dump(mode="json"))


def _try_export_parquet(csv_path: Path) -> bool:
    """Optionally export Parquet alongside CSV when pyarrow is available."""
    try:
        import pyarrow.csv as pv_csv  # type: ignore[import-not-found]
        import pyarrow.parquet as pq  # type: ignore[import-not-found]
    except ImportError:
        return False

    table = pv_csv.read_csv(csv_path)
    pq.write_table(table, csv_path.with_suffix(".parquet"))
    return True


def generate_bronze_dataset(
    bronze_dir: Path,
    raw_olist_dir: Path | None = None,
    seed: int = 42,
    num_physical_stores: int = 45,
    num_days: int = 180,
    anchor_end_date: date = date(2026, 10, 31),
) -> GenerationSummary:
    """Generate deterministic Bronze retail tables validated by Pydantic contracts."""
    rng = random.Random(seed)
    bronze_dir.mkdir(parents=True, exist_ok=True)
    start_date = anchor_end_date - timedelta(days=num_days - 1)

    olist_seeds = _load_olist_product_seeds(raw_olist_dir) if raw_olist_dir else []
    source_mode = "olist_hybrid" if olist_seeds else "synthetic_olist_schema"

    # 1. Stores (45 physical stores + 1 e-commerce + 3 DCs)
    stores: list[StoreRecord] = []
    states = list(REGIONS_BY_STATE.keys())
    for idx in range(1, num_physical_stores + 1):
        st = states[(idx - 1) % len(states)]
        region, cities = REGIONS_BY_STATE[st]
        city = cities[(idx - 1) % len(cities)]
        opened = date(2020, 1, 15) + timedelta(days=idx * 45)
        sss_eligible = opened <= (anchor_end_date - timedelta(days=365))
        stores.append(
            StoreRecord(
                store_id=f"STR-{idx:03d}",
                store_code=f"LJ{idx:03d}",
                store_name=f"Loja {city} #{idx:02d}",
                channel="physical_store",
                region=region,  # type: ignore[arg-type]
                state=st,
                city=city,
                opened_date=opened,
                same_store_eligible=sss_eligible,
            )
        )

    stores.append(
        StoreRecord(
            store_id="ECOM-01",
            store_code="ECOM01",
            store_name="Canal Digital Omnichannel",
            channel="ecommerce",
            region="Sudeste",
            state="SP",
            city="São Paulo",
            opened_date=date(2019, 3, 1),
            same_store_eligible=True,
        )
    )
    dcs = [("SP", "Cajamar"), ("PR", "Curitiba"), ("PE", "Recife")]
    for dc_idx, (st, city) in enumerate(dcs, 1):
        region, _ = REGIONS_BY_STATE[st]
        stores.append(
            StoreRecord(
                store_id=f"DC-{dc_idx:02d}",
                store_code=f"CD{dc_idx:02d}",
                store_name=f"Centro de Distribuição {city}",
                channel="distribution_center",
                region=region,  # type: ignore[arg-type]
                state=st,
                city=city,
                opened_date=date(2018, 6, 1),
                same_store_eligible=True,
            )
        )

    # 2. Products with SCD Type 2 Cost & Price History (60 SKUs, 2-3 versions each)
    product_history: list[ProductCostHistoryRecord] = []
    sku_ids: list[str] = []
    sku_abc: dict[str, str] = {}
    sku_latest_price: dict[str, float] = {}
    sku_cost_timeline: dict[str, list[ProductCostHistoryRecord]] = {}

    num_skus = 60
    for idx in range(1, num_skus + 1):
        if idx <= 12:
            abc = "A"
        elif idx <= 30:
            abc = "B"
        else:
            abc = "C"

        cat_name, price_rng, cmv_ratio_rng = CATEGORIES[(idx - 1) % len(CATEGORIES)]
        if idx - 1 < len(olist_seeds):
            raw_pid, raw_cat = olist_seeds[idx - 1]
            product_id = f"SKU-{raw_pid}"
            cat_name = raw_cat
        else:
            product_id = f"SKU-{idx:04d}"

        sku_ids.append(product_id)
        sku_abc[product_id] = abc

        base_price = round(rng.uniform(*price_rng), 2)
        base_cost = round(base_price * rng.uniform(*cmv_ratio_rng), 2)

        # Split history into 2 or 3 non-overlapping SCD2 windows inside date range
        split_1 = start_date + timedelta(days=60 + (idx % 15))
        has_three_versions = idx % 3 == 0
        split_2 = start_date + timedelta(days=125 + (idx % 10))

        cost_v2 = round(min(base_cost * rng.uniform(1.10, 1.24), base_price * 0.88), 2)
        price_v2 = round(base_price * rng.uniform(1.00, 1.06), 2)

        versions: list[ProductCostHistoryRecord] = []
        versions.append(
            ProductCostHistoryRecord(
                product_version_sk=f"{product_id}-V1",
                product_id=product_id,
                sku_code=f"EAN{789000 + idx}",
                product_name=f"{cat_name} Item {idx:02d}",
                category=cat_name,
                abc_class=abc,  # type: ignore[arg-type]
                list_price_brl=base_price,
                unit_cost_brl=base_cost,
                effective_from=start_date,
                effective_to=split_1 - timedelta(days=1),
                is_current=False,
            )
        )

        if has_three_versions:
            cost_v3 = round(min(cost_v2 * rng.uniform(1.08, 1.15), price_v2 * 0.90), 2)
            price_v3 = round(price_v2 * 1.04, 2)
            versions.append(
                ProductCostHistoryRecord(
                    product_version_sk=f"{product_id}-V2",
                    product_id=product_id,
                    sku_code=f"EAN{789000 + idx}",
                    product_name=f"{cat_name} Item {idx:02d}",
                    category=cat_name,
                    abc_class=abc,  # type: ignore[arg-type]
                    list_price_brl=price_v2,
                    unit_cost_brl=cost_v2,
                    effective_from=split_1,
                    effective_to=split_2 - timedelta(days=1),
                    is_current=False,
                )
            )
            versions.append(
                ProductCostHistoryRecord(
                    product_version_sk=f"{product_id}-V3",
                    product_id=product_id,
                    sku_code=f"EAN{789000 + idx}",
                    product_name=f"{cat_name} Item {idx:02d}",
                    category=cat_name,
                    abc_class=abc,  # type: ignore[arg-type]
                    list_price_brl=price_v3,
                    unit_cost_brl=cost_v3,
                    effective_from=split_2,
                    effective_to=None,
                    is_current=True,
                )
            )
            sku_latest_price[product_id] = price_v3
        else:
            versions.append(
                ProductCostHistoryRecord(
                    product_version_sk=f"{product_id}-V2",
                    product_id=product_id,
                    sku_code=f"EAN{789000 + idx}",
                    product_name=f"{cat_name} Item {idx:02d}",
                    category=cat_name,
                    abc_class=abc,  # type: ignore[arg-type]
                    list_price_brl=price_v2,
                    unit_cost_brl=cost_v2,
                    effective_from=split_1,
                    effective_to=None,
                    is_current=True,
                )
            )
            sku_latest_price[product_id] = price_v2

        product_history.extend(versions)
        sku_cost_timeline[product_id] = versions

    # Helper to look up list price on order date
    def price_on_date(product_id: str, d: date) -> float:
        for ver in sku_cost_timeline[product_id]:
            end_d = ver.effective_to or date(9999, 12, 31)
            if ver.effective_from <= d <= end_d:
                return ver.list_price_brl
        return sku_latest_price[product_id]

    # 3. Orders & Order Items (Omnichannel Sales)
    sales_stores = [s for s in stores if s.channel in ("physical_store", "ecommerce")]
    store_state_map = {s.store_id: s.state for s in sales_stores}
    sku_weights = [6 if sku_abc[p] == "A" else (3 if sku_abc[p] == "B" else 1) for p in sku_ids]

    orders: list[OrderHeaderRecord] = []
    order_items: list[OrderItemRecord] = []

    orders_per_day = 25
    order_counter = 1
    for day_offset in range(num_days):
        cur_date = start_date + timedelta(days=day_offset)
        # Weekend boost
        day_count = orders_per_day + (7 if cur_date.weekday() >= 4 else 0)
        for _ in range(day_count):
            # 22% e-commerce, 78% physical store
            if rng.random() < 0.22:
                store = sales_stores[-1]  # ECOM-01
            else:
                store = rng.choice(sales_stores[:-1])

            status_roll = rng.random()
            if status_roll < 0.78:
                status = "delivered"
            elif status_roll < 0.88:
                status = "invoiced"
            elif status_roll < 0.94:
                status = "canceled"
            else:
                status = "returned"

            freight = round(rng.uniform(14.0, 48.0), 2) if store.channel == "ecommerce" else 0.0
            ts = datetime.combine(cur_date, time(rng.randint(9, 21), rng.randint(0, 59)))
            oid = f"ORD-{order_counter:06d}"
            cust_id = f"CUST-{rng.randint(1, 1400):05d}"

            orders.append(
                OrderHeaderRecord(
                    order_id=oid,
                    customer_id=cust_id,
                    store_id=store.store_id,
                    channel=store.channel,  # type: ignore[arg-type]
                    order_status=status,  # type: ignore[arg-type]
                    order_timestamp=ts,
                    order_date=cur_date,
                    freight_brl=freight,
                )
            )

            n_items = rng.choices([1, 2, 3], weights=[0.55, 0.30, 0.15])[0]
            chosen_skus = rng.choices(sku_ids, weights=sku_weights, k=n_items)
            tax_rate = TAX_BY_STATE[store_state_map[store.store_id]]

            for seq, pid in enumerate(chosen_skus, start=1):
                qty = rng.choices([1, 2, 3], weights=[0.72, 0.20, 0.08])[0]
                unit_price = price_on_date(pid, cur_date)
                disc_pct = rng.choice([0.0, 0.0, 0.05, 0.10, 0.15])
                discount = round(qty * unit_price * disc_pct, 2)
                order_items.append(
                    OrderItemRecord(
                        order_id=oid,
                        order_item_seq=seq,
                        product_id=pid,
                        quantity=qty,
                        gross_unit_price_brl=unit_price,
                        discount_brl=discount,
                        tax_rate=tax_rate,
                    )
                )
            order_counter += 1

    # 4. Suppliers Master (12 industrial suppliers) & Purchase Order Deliveries (Sell-in)
    supplier_specs = [
        ("SUP-001", "TecnoBrasil Indústria S.A.", "Eletrônicos", 5, 45, "SP"),
        ("SUP-002", "MegaVolt Importadora Ltda", "Eletrônicos", 7, 30, "SC"),
        ("SUP-003", "LarConforto Manufatura", "Casa & Cozinha", 6, 45, "PR"),
        ("SUP-004", "Alumínio Paulista Ltda", "Casa & Cozinha", 5, 60, "SP"),
        ("SUP-005", "Têxtil Sul Confecções", "Moda & Acessórios", 8, 60, "SC"),
        ("SUP-006", "Moda Urbana Distribuidora", "Moda & Acessórios", 10, 45, "SP"),
        ("SUP-007", "Essência Viva Cosméticos", "Beleza & Perfumaria", 4, 45, "SP"),
        ("SUP-008", "Dermacare Laboratórios", "Beleza & Perfumaria", 6, 60, "RJ"),
        ("SUP-009", "FitPro Equipamentos", "Esporte & Lazer", 7, 45, "MG"),
        ("SUP-010", "Ativa Sports Indústria", "Esporte & Lazer", 11, 30, "RS"),
        ("SUP-011", "Sabor Real Alimentos", "Alimentos & Bebidas", 4, 30, "SP"),
        ("SUP-012", "Vale Verde Bebidas", "Alimentos & Bebidas", 5, 30, "PR"),
    ]
    suppliers = [
        SupplierRecord(
            supplier_id=sid,
            supplier_name=name,
            category_specialty=cat,
            contract_lead_time_days=sla,
            payment_terms_days=pmp,
            state=st,
        )
        for sid, name, cat, sla, pmp, st in supplier_specs
    ]
    suppliers_by_cat: dict[str, list[SupplierRecord]] = {}
    for sup in suppliers:
        suppliers_by_cat.setdefault(sup.category_specialty, []).append(sup)
    problem_suppliers = {"SUP-002", "SUP-006", "SUP-010"}

    deliveries: list[SupplierDeliveryRecord] = []
    dest_ids = ["DC-01", "DC-02", "DC-03"] + [s.store_id for s in sales_stores[:15]]
    max_po_offset = max(0, num_days - 17)
    for d_idx in range(1, 541):
        po_date = start_date + timedelta(days=rng.randint(0, max_po_offset))
        pid = rng.choice(sku_ids)
        sku_cat = sku_cost_timeline[pid][0].category
        cat_sups = suppliers_by_cat.get(sku_cat)
        supplier = rng.choice(cat_sups) if cat_sups else rng.choice(suppliers)
        sla_days = supplier.contract_lead_time_days
        expected_date = po_date + timedelta(days=sla_days)

        # Simulate realistic OTIF degradation on bottleneck suppliers
        is_bottleneck = supplier.supplier_id in problem_suppliers
        delay_prob = 0.52 if is_bottleneck else 0.14
        cut_prob = 0.44 if is_bottleneck else 0.12

        delay_days = rng.randint(1, 5) if rng.random() < delay_prob else rng.randint(-1, 0)
        actual_date = max(po_date + timedelta(days=1), expected_date + timedelta(days=delay_days))
        actual_date = min(actual_date, anchor_end_date)

        ordered_qty = rng.randint(40, 260)
        if rng.random() < cut_prob:
            cut_factor = rng.uniform(0.65, 0.90) if is_bottleneck else rng.uniform(0.82, 0.96)
            received_qty = max(1, int(round(ordered_qty * cut_factor)))
        else:
            received_qty = ordered_qty

        cost_at_date = next(
            v.unit_cost_brl
            for v in sku_cost_timeline[pid]
            if v.effective_from <= po_date <= (v.effective_to or date(9999, 12, 31))
        )
        on_time = actual_date <= expected_date
        in_full = received_qty >= ordered_qty
        deliveries.append(
            SupplierDeliveryRecord(
                delivery_id=f"DEL-{d_idx:05d}",
                purchase_order_id=f"PO-{((d_idx - 1) // 2) + 1:05d}",
                supplier_id=supplier.supplier_id,
                destination_store_id=rng.choice(dest_ids),
                product_id=pid,
                po_date=po_date,
                expected_delivery_date=expected_date,
                delivery_date=actual_date,
                ordered_qty=ordered_qty,
                received_qty=received_qty,
                unit_cost_brl=cost_at_date,
                on_time_flag=on_time,
                in_full_flag=in_full,
                otif_flag=on_time and in_full,
            )
        )

    # 5. Inventory Daily Snapshots (last 14 days across 15 flagship stores x 60 SKUs)
    inventory_snapshots: list[InventoryDailySnapshotRecord] = []
    snapshot_stores = [s.store_id for s in sales_stores[:15]]
    for day_back in range(14):
        snap_date = anchor_end_date - timedelta(days=day_back)
        for store_id in snapshot_stores:
            for pid in sku_ids:
                abc = sku_abc[pid]
                avg_sales = 3.2 if abc == "A" else (1.4 if abc == "B" else 0.35)
                # Inject realistic retail pathologies deterministically (stable across runs)
                digest = hashlib.sha256(f"{store_id}:{pid}:{day_back}".encode()).digest()
                h = int.from_bytes(digest[:2], "big") % 100
                if abc == "A" and h < 12:
                    # Curve A Stockout
                    qty = 0
                    days_no_sale = rng.randint(1, 5)
                    stockout = True
                    overstock = False
                    phantom = False
                elif abc in ("A", "B") and h >= 94:
                    # Phantom Inventory: positive system stock, >= 15 days without sales
                    qty = rng.randint(4, 18)
                    days_no_sale = rng.randint(15, 28)
                    stockout = False
                    overstock = False
                    phantom = True
                elif abc == "C" and h < 22:
                    # Curve C Overstock (> 90 days cover)
                    qty = rng.randint(45, 110)
                    days_no_sale = rng.randint(4, 12)
                    stockout = False
                    overstock = True
                    phantom = False
                else:
                    qty = int(round(avg_sales * rng.uniform(8.0, 28.0)))
                    days_no_sale = rng.randint(0, 3 if abc == "A" else 7)
                    stockout = qty == 0
                    overstock = (qty / max(avg_sales, 0.1)) > 90
                    phantom = False

                inventory_snapshots.append(
                    InventoryDailySnapshotRecord(
                        snapshot_date=snap_date,
                        store_id=store_id,
                        product_id=pid,
                        system_stock_qty=qty,
                        avg_daily_sales_qty=round(avg_sales, 2),
                        days_since_last_sale=days_no_sale,
                        stockout_flag=stockout,
                        overstock_flag=overstock,
                        phantom_inventory_flag=phantom,
                    )
                )

    outputs: list[tuple[str, list[BaseModel]]] = [
        ("stores.csv", stores),
        ("suppliers.csv", suppliers),
        ("product_cost_history.csv", product_history),
        ("order_headers.csv", orders),
        ("order_items.csv", order_items),
        ("supplier_deliveries.csv", deliveries),
        ("inventory_daily_snapshots.csv", inventory_snapshots),
    ]

    parquet_exported = False
    for filename, model_rows in outputs:
        csv_path = bronze_dir / filename
        _write_csv(csv_path, model_rows)
        if _try_export_parquet(csv_path):
            parquet_exported = True

    return GenerationSummary(
        bronze_dir=bronze_dir,
        source_mode=source_mode,
        stores_count=len(stores),
        suppliers_count=len(suppliers),
        product_versions_count=len(product_history),
        orders_count=len(orders),
        order_items_count=len(order_items),
        deliveries_count=len(deliveries),
        inventory_snapshots_count=len(inventory_snapshots),
        parquet_exported=parquet_exported,
    )
