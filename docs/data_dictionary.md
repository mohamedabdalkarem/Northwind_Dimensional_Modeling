# Data Dictionary

This document describes the Northwind analytics model: every layer, every model, the
grain of every fact, and the meaning of the columns exposed to BI and analytics users.
The dbt project is the source of truth for column-level documentation and lineage; run
`dbt docs generate` and `dbt docs serve` from `dbt_modeling/` to browse the generated
site.

## 1. Conventions

### Model naming

| Prefix | Meaning | Example |
|---|---|---|
| `stg_northwind__` | Staging model: typed and standardized source data | `stg_northwind__orders` |
| `dim_` | Dimension: descriptive entity with a surrogate key | `dim_customer` |
| `fct_` | Fact: business-process measurement at a declared grain | `fct_sales_transaction` |
| `obt_` | One Big Table: flat, reporting-ready join of facts and dimensions | `obt_sales_overview` |

### Keys

- **Natural keys** are the source identifiers (`id`, `order_id`, `product_id`, etc.)
  and are retained in dimensions and facts for traceability.
- **Surrogate keys** in dimensions are MD5 hashes produced by
  `dbt_utils.generate_surrogate_key(['id'])`. Fact tables join on these keys.
- **Unknown members** use the string key `'-1'` in dimensions and the integer key `-1`
  in the date dimension. Facts coalesce unresolved foreign keys to the unknown member
  so that a missing dimension row does not drop a fact row.
- **Date keys** use the integer `yyyymmdd` form (for example, `20060315`) and join to
  `dim_date_calendar.date_key`.

### Metadata columns

| Column | Layers | Meaning |
|---|---|---|
| `_loaded_at` | Raw, staging, facts, OBTs | Load timestamp. Staging exposes the Snowflake `TIMESTAMP_LTZ` load time; facts and OBTs cast it to `TIMESTAMP_NTZ`. |
| `_source_file` | Raw, staging | S3 file that produced the row. |
| `_load_id` | Raw, staging | dlt load identifier for the run that produced the row. |
| `modified_at` | Staging | Source-system modification timestamp, converted from an epoch number. |

### Additivity

- `gross_amount`, `net_amount`, and `quantity` in `fct_sales_transaction` are fully
  additive across all dimensions, including dates.
- `units_in_stock` in `fct_inventory_snapshot` and `obt_product_inventory` is
  **semi-additive**: it can be summed across products but not across dates, because
  summing daily balances double-counts stock.

### Unknown members

Every entity dimension includes an unknown member row (`-1`) with `'Unknown'` labels
and null descriptive attributes. The date dimension uses `-1` as its unknown member
key with zero/`Unknown` attributes and a `1900-01-01` date sentinel. Facts never point
at a missing dimension member; they point at `-1` instead.

## 2. Layer Map

| Layer | Snowflake location | Materialization | Grain |
|---|---|---|---|
| Raw | `RAW_DB.NORTHWIND` | Tables | One row per source row per load, stored as `VARIANT`. |
| Staging | `ANALYTICS_DB.STAGING` | Views | One row per landed source row. |
| Dimensions | `ANALYTICS_DB.MARTS` | Tables | One row per entity, plus the unknown member. |
| Facts | `ANALYTICS_DB.MARTS` | Incremental tables or full table | Declared per fact below. |
| OBTs | `ANALYTICS_DB.MARTS` | Views | Inherited from the underlying fact. |
| Snapshots | `ANALYTICS_DB.SNAPSHOTS` | dbt snapshots | One row per entity per change. |

## 3. Raw Layer

Every raw table has the same four columns:

| Column | Type | Description |
|---|---|---|
| `raw_data` | `VARIANT` | The complete source row exactly as dlt wrote it to Parquet. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Snowflake-side `COPY INTO` timestamp. |
| `_source_file` | `VARCHAR` | Staged file that produced the row. |
| `_load_id` | `VARCHAR` | dlt load identifier for the run. |

The following tables are landed by dlt. The last column shows whether a staging model
currently consumes the table.

| Raw table | Description | Staged |
|---|---|---|
| `customers` | Customer master data. | Yes |
| `employees` | Employee master data. | Yes |
| `shippers` | Shipper master data. | Yes |
| `suppliers` | Supplier master data. | Yes |
| `products` | Product catalog and inventory attributes. | Yes |
| `orders` | Order headers. | Yes |
| `order_details` | Order line items. | Yes |
| `invoices` | Invoice headers and due dates. | Yes |
| `inventory_transactions` | Stock movements. | Yes |
| `purchase_orders` | Purchase order headers. | Yes |
| `orders_status` | Order status lookup. | No |
| `orders_tax_status` | Tax status lookup. | No |
| `order_details_status` | Order line status lookup. | No |
| `purchase_order_status` | Purchase order status lookup. | No |
| `inventory_transaction_types` | Inventory transaction type lookup. | No |
| `privileges` | Employee privilege lookup. | No |
| `employee_privileges` | Employee-to-privilege bridge. | No |
| `purchase_order_details` | Purchase order line items. | No |

The source definitions, freshness thresholds, and source table descriptions live in
`dbt_modeling/models/staging/source.yml`. Freshness warns after 12 hours and errors
after 24 hours without a fresh `_loaded_at`.

## 4. Staging Models

All staging models are views in `ANALYTICS_DB.STAGING`. They trim text values, convert
empty strings to null, cast source epoch numbers to `TIMESTAMP_NTZ`, and expose the
source columns with stable names.

### 4.1 Shared party profile

The following models share the same column contract:

- `stg_northwind__customers`
- `stg_northwind__employees`
- `stg_northwind__shippers`
- `stg_northwind__suppliers`

Grain: one row per source record.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source natural key. |
| `company` | `VARCHAR` | Company name. |
| `last_name` | `VARCHAR` | Contact last name. |
| `first_name` | `VARCHAR` | Contact first name. |
| `email_address` | `VARCHAR` | Email address. |
| `job_title` | `VARCHAR` | Job title. |
| `business_phone` | `VARCHAR` | Business phone. |
| `home_phone` | `VARCHAR` | Home phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `fax_number` | `VARCHAR` | Fax number. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `notes` | `VARCHAR` | Free-text notes. |
| `attachments` | `VARCHAR` | Source attachment metadata. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.2 `stg_northwind__products`

Grain: one row per source product record.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source natural key. |
| `product_code` | `VARCHAR` | Human-readable product code. |
| `product_name` | `VARCHAR` | Product display name. |
| `description` | `VARCHAR` | Product description. |
| `category` | `VARCHAR` | Product category. |
| `quantity_per_unit` | `VARCHAR` | Package size description. |
| `supplier_ids` | `VARCHAR` | Source supplier identifier list. |
| `attachments` | `VARCHAR` | Source attachment metadata. |
| `standard_cost` | `NUMBER(19,4)` | Standard cost. |
| `list_price` | `NUMBER(19,4)` | List price. |
| `reorder_level` | `NUMBER` | Stock level that triggers reorder. |
| `target_level` | `NUMBER` | Target stock level. |
| `minimum_reorder_quantity` | `NUMBER` | Minimum reorder quantity. |
| `discontinued` | `BOOLEAN` | Whether the product is discontinued. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.3 `stg_northwind__orders`

Grain: one row per source order header.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source order key. |
| `employee_id` | `NUMBER` | FK to `stg_northwind__employees.id`. |
| `customer_id` | `NUMBER` | FK to `stg_northwind__customers.id`. |
| `shipper_id` | `NUMBER` | FK to `stg_northwind__shippers.id`. |
| `status_id` | `NUMBER` | Order status: 0 New, 1 Invoiced, 2 Shipped, 3 Closed. |
| `tax_status_id` | `NUMBER` | Tax status: 0 Tax Exempt, 1 Taxable. |
| `order_date` | `TIMESTAMP_NTZ` | Date the order was placed. |
| `shipped_date` | `TIMESTAMP_NTZ` | Date the order shipped. |
| `paid_date` | `TIMESTAMP_NTZ` | Date the order was paid. |
| `ship_name` | `VARCHAR` | Shipping recipient name. |
| `ship_address` | `VARCHAR` | Shipping street address. |
| `ship_city` | `VARCHAR` | Shipping city. |
| `ship_state_province` | `VARCHAR` | Shipping state or province. |
| `ship_zip_postal_code` | `VARCHAR` | Shipping ZIP or postal code. |
| `ship_country_region` | `VARCHAR` | Shipping country or region. |
| `shipping_fee` | `NUMBER(19,4)` | Shipping fee. |
| `taxes` | `NUMBER(19,4)` | Tax amount. |
| `tax_rate` | `FLOAT` | Tax rate. |
| `payment_type` | `VARCHAR` | Payment type. |
| `notes` | `VARCHAR` | Free-text notes. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.4 `stg_northwind__order_details`

Grain: one row per source order line.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source order line key. |
| `order_id` | `NUMBER` | FK to `stg_northwind__orders.id`. |
| `product_id` | `NUMBER` | FK to `stg_northwind__products.id`. |
| `status_id` | `NUMBER` | Line status: 0 None, 1 Allocated, 2 Invoiced, 3 Shipped, 4 On Order, 5 No Stock. |
| `purchase_order_id` | `NUMBER` | Related purchase order, when applicable. |
| `inventory_id` | `NUMBER` | Related inventory transaction, when applicable. |
| `date_allocated` | `TIMESTAMP_NTZ` | Date the line was allocated. |
| `quantity` | `NUMBER` | Units ordered on this line. |
| `unit_price` | `NUMBER(19,4)` | Price per unit on this line. |
| `discount` | `FLOAT` | Discount rate, 0-1. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.5 `stg_northwind__invoices`

Grain: one row per source invoice.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source invoice key. |
| `order_id` | `NUMBER` | FK to `stg_northwind__orders.id`. |
| `invoice_date` | `TIMESTAMP_NTZ` | Invoice date. |
| `due_date` | `TIMESTAMP_NTZ` | Payment due date; used as the delivery commitment in `fct_order_lifecycle`. |
| `tax` | `NUMBER(19,4)` | Tax amount. |
| `shipping` | `NUMBER(19,4)` | Shipping amount. |
| `amount_due` | `NUMBER(19,4)` | Amount due. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.6 `stg_northwind__inventory_transactions`

Grain: one row per source inventory transaction.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source transaction key. |
| `product_id` | `NUMBER` | FK to `stg_northwind__products.id`. |
| `transaction_type` | `NUMBER` | 1 Purchased, 2 Sold, 3 On Hold, 4 Waste. |
| `purchase_order_id` | `NUMBER` | Related purchase order, when applicable. |
| `customer_order_id` | `NUMBER` | Related customer order, when applicable. |
| `quantity` | `NUMBER` | Units moved by the transaction. |
| `transaction_created_date` | `TIMESTAMP_NTZ` | Transaction creation timestamp. |
| `transaction_modified_date` | `TIMESTAMP_NTZ` | Transaction modification timestamp. |
| `comments` | `VARCHAR` | Free-text comments. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

### 4.7 `stg_northwind__purchase_orders`

Grain: one row per source purchase order.

| Column | Type | Description |
|---|---|---|
| `id` | `NUMBER` | Source purchase order key. |
| `supplier_id` | `NUMBER` | FK to `stg_northwind__suppliers.id`. |
| `status_id` | `NUMBER` | 0 New, 1 Submitted, 2 Approved, 3 Closed. |
| `created_by` | `NUMBER` | Employee who created the order. |
| `approved_by` | `NUMBER` | Employee who approved the order. |
| `submitted_by` | `NUMBER` | Employee who submitted the order. |
| `creation_date` | `TIMESTAMP_NTZ` | Creation date. |
| `submitted_date` | `TIMESTAMP_NTZ` | Submission date. |
| `approved_date` | `TIMESTAMP_NTZ` | Approval date. |
| `expected_date` | `TIMESTAMP_NTZ` | Expected delivery date. |
| `payment_date` | `TIMESTAMP_NTZ` | Payment date. |
| `shipping_fee` | `NUMBER(19,4)` | Shipping fee. |
| `taxes` | `NUMBER(19,4)` | Tax amount. |
| `payment_amount` | `NUMBER(19,4)` | Payment amount. |
| `payment_method` | `VARCHAR` | Payment method. |
| `notes` | `VARCHAR` | Free-text notes. |
| `modified_at` | `TIMESTAMP_NTZ` | Source modification timestamp. |
| `_loaded_at` | `TIMESTAMP_LTZ` | Ingestion timestamp. |
| `_source_file` | `VARCHAR` | Source file. |
| `_load_id` | `VARCHAR` | dlt load identifier. |

## 5. Dimensions

Dimensions are Type 1 (overwrite) tables in `ANALYTICS_DB.MARTS`. The entity
dimensions (`dim_customer`, `dim_employee`, `dim_shipper`, `dim_supplier`, and
`dim_product`) deduplicate staging rows with
`row_number() over (partition by id order by _loaded_at desc)` and union an unknown
member. `dim_date_calendar` is generated from a date spine instead.

### 5.1 `dim_date_calendar`

Grain: one row per calendar date, plus the unknown member.

The calendar spine starts at 1990-01-01. `dbt_utils.date_spine` treats the end date as
exclusive, so the last populated date is 2030-12-30. Including the unknown member, the
model contains 14,975 rows.

| Column | Type | Description |
|---|---|---|
| `date_key` | `NUMBER` | Surrogate key, `yyyymmdd` as an integer. `-1` for the unknown member. |
| `date_day` | `DATE` | Full calendar date. The unknown member uses `1900-01-01` as a sentinel. |
| `day_of_month` | `NUMBER` | Day of month, 1-31. |
| `month_of_year` | `NUMBER` | Month number, 1-12. |
| `quarter_of_year` | `NUMBER` | Quarter, 1-4. |
| `year_number` | `NUMBER` | Calendar year. |
| `day_name` | `VARCHAR` | Day name, for example `Monday`. |
| `month_name` | `VARCHAR` | Month name, for example `January`. |
| `iso_week_of_year` | `NUMBER` | ISO week number. |
| `fiscal_period` | `NUMBER` | Fiscal period; fiscal year equals calendar year, so this equals `month_of_year`. |
| `is_weekend` | `BOOLEAN` | True for Saturday and Sunday. |
| `is_holiday` | `BOOLEAN` | True for recognized US federal holidays. |

### 5.2 Role-playing date views

`dim_order_date`, `dim_ship_date`, and `dim_required_date` are views over
`dim_date_calendar` with the same two columns:

| Column | Type | Description |
|---|---|---|
| `date_key` | `NUMBER` | FK to `dim_date_calendar.date_key`. |
| `date_day` | `DATE` | Full calendar date. |

They exist so a fact with multiple date roles can join the same calendar without
ambiguous column names.

### 5.3 `dim_customer`

Grain: one row per customer, plus the unknown member.

| Column | Type | Description |
|---|---|---|
| `customer_key` | `VARCHAR` | Surrogate key, MD5 of the natural key. Primary key. |
| `customer_id` | `NUMBER` | Source natural key, unique. |
| `company_name` | `VARCHAR` | Customer company name. |
| `contact_first_name` | `VARCHAR` | Contact first name. |
| `contact_last_name` | `VARCHAR` | Contact last name. |
| `contact_full_name` | `VARCHAR` | Contact full name. |
| `contact_job_title` | `VARCHAR` | Contact job title. |
| `email_address` | `VARCHAR` | Email address. |
| `business_phone` | `VARCHAR` | Business phone. |
| `home_phone` | `VARCHAR` | Home phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `fax_number` | `VARCHAR` | Fax number. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `notes` | `VARCHAR` | Free-text notes. |

### 5.4 `dim_employee`

Grain: one row per employee, plus the unknown member.

| Column | Type | Description |
|---|---|---|
| `employee_key` | `VARCHAR` | Surrogate key. Primary key. |
| `employee_id` | `NUMBER` | Source natural key, unique. |
| `first_name` | `VARCHAR` | First name. |
| `last_name` | `VARCHAR` | Last name. |
| `full_name` | `VARCHAR` | Full name. |
| `job_title` | `VARCHAR` | Job title. |
| `email_address` | `VARCHAR` | Email address. |
| `business_phone` | `VARCHAR` | Business phone. |
| `home_phone` | `VARCHAR` | Home phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `fax_number` | `VARCHAR` | Fax number. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `notes` | `VARCHAR` | Free-text notes. |

### 5.5 `dim_shipper`

Grain: one row per shipper, plus the unknown member.

| Column | Type | Description |
|---|---|---|
| `shipper_key` | `VARCHAR` | Surrogate key. Primary key. |
| `shipper_id` | `NUMBER` | Source natural key, unique. |
| `company_name` | `VARCHAR` | Shipper company name. |
| `contact_first_name` | `VARCHAR` | Contact first name. |
| `contact_last_name` | `VARCHAR` | Contact last name. |
| `contact_full_name` | `VARCHAR` | Contact full name. |
| `contact_job_title` | `VARCHAR` | Contact job title. |
| `email_address` | `VARCHAR` | Email address. |
| `business_phone` | `VARCHAR` | Business phone. |
| `home_phone` | `VARCHAR` | Home phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `fax_number` | `VARCHAR` | Fax number. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `notes` | `VARCHAR` | Free-text notes. |

### 5.6 `dim_supplier`

Grain: one row per supplier, plus the unknown member.

| Column | Type | Description |
|---|---|---|
| `supplier_key` | `VARCHAR` | Surrogate key. Primary key. |
| `supplier_id` | `NUMBER` | Source natural key, unique. |
| `company_name` | `VARCHAR` | Supplier company name. |
| `contact_first_name` | `VARCHAR` | Contact first name. |
| `contact_last_name` | `VARCHAR` | Contact last name. |
| `contact_full_name` | `VARCHAR` | Contact full name. |
| `contact_job_title` | `VARCHAR` | Contact job title. |
| `email_address` | `VARCHAR` | Email address. |
| `business_phone` | `VARCHAR` | Business phone. |
| `home_phone` | `VARCHAR` | Home phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `fax_number` | `VARCHAR` | Fax number. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `notes` | `VARCHAR` | Free-text notes. |

### 5.7 `dim_product`

Grain: one row per product, plus the unknown member.

| Column | Type | Description |
|---|---|---|
| `product_key` | `VARCHAR` | Surrogate key. Primary key. |
| `product_id` | `NUMBER` | Source natural key, unique. |
| `product_code` | `VARCHAR` | Product code. |
| `product_name` | `VARCHAR` | Product display name. |
| `description` | `VARCHAR` | Product description. |
| `category` | `VARCHAR` | Product category. |
| `quantity_per_unit` | `VARCHAR` | Package size description. |
| `standard_cost` | `NUMBER` | Standard cost. |
| `list_price` | `NUMBER` | List price. |
| `reorder_level` | `NUMBER` | Stock level that triggers reorder. |
| `target_level` | `NUMBER` | Target stock level. |
| `minimum_reorder_quantity` | `NUMBER` | Minimum reorder quantity. |
| `discontinued` | `BOOLEAN` | Whether the product is discontinued. |

## 6. Facts

### 6.1 `fct_sales_transaction`

**Grain:** one row per order line (one row per `stg_northwind__order_details`
record).

**Materialization:** incremental table, merged on `order_line_id`, with a 3-day
lookback controlled by `fact_sales_lookback_days`. Clustered by
`(order_date_key, customer_key)`.

| Column | Type | Description |
|---|---|---|
| `order_line_id` | `NUMBER` | Natural key from `order_details.id`. Primary key and merge key. |
| `order_number` | `NUMBER` | Degenerate dimension: the order id. |
| `order_date` | `DATE` | Degenerate dimension: order date. |
| `order_date_key` | `NUMBER` | FK to `dim_date_calendar`. |
| `customer_key` | `VARCHAR` | FK to `dim_customer`. |
| `employee_key` | `VARCHAR` | FK to `dim_employee`. |
| `shipper_key` | `VARCHAR` | FK to `dim_shipper`. |
| `product_key` | `VARCHAR` | FK to `dim_product`. |
| `quantity` | `NUMBER` | Units sold on the line. Additive. |
| `unit_price` | `NUMBER` | Price per unit at time of sale. |
| `discount` | `FLOAT` | Discount rate, 0-1. |
| `gross_amount` | `NUMBER(38,9)` | `quantity * unit_price`, before discount. Additive. |
| `net_amount` | `NUMBER(38,9)` | `quantity * unit_price * (1 - discount)`. Additive. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Greatest of order-line load time and order modification time. |

### 6.2 `fct_order_lifecycle`

**Grain:** one row per order (one row per `stg_northwind__orders` record).

**Materialization:** incremental table, merged on `order_id`, with a 3-day lookback
controlled by `fact_lifecycle_lookback_days`. Clustered by
`(order_date_key, required_date_key, shipped_date_key)`.

| Column | Type | Description |
|---|---|---|
| `order_id` | `NUMBER` | Natural key from `orders.id`. Primary key and merge key. |
| `order_date_key` | `NUMBER` | FK to `dim_date_calendar`, from `orders.order_date`. |
| `required_date_key` | `NUMBER` | FK to `dim_date_calendar`, from `invoices.due_date`. `-1` when no due date exists. |
| `shipped_date_key` | `NUMBER` | FK to `dim_date_calendar`, from `orders.shipped_date`. `-1` while unshipped. |
| `order_date` | `DATE` | Degenerate dimension: order date. |
| `required_date` | `DATE` | Degenerate dimension: delivery commitment from `invoices.due_date`. |
| `shipped_date` | `DATE` | Degenerate dimension: ship date. |
| `days_to_ship` | `NUMBER` | `datediff(day, order_date, shipped_date)`. |
| `days_late` | `NUMBER` | `datediff(day, coalesce(due_date, order_date), shipped_date)`. Positive means shipped after the commitment. |
| `is_shipped` | `BOOLEAN` | True once the order has a ship date. |
| `is_late` | `BOOLEAN` | True when `shipped_date > required_date`. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Greatest of the order and invoice load/modification timestamps. |

### 6.3 `fct_inventory_snapshot`

**Grain:** one row per product per snapshot date.

**Materialization:** full table rebuild. Clustered by
`(snapshot_date_key, product_key)` and protected by a unique-combination test.

The model cross-joins the calendar with products and computes a running stock balance
from `inventory_transactions`:

- Purchased (`transaction_type = 1`) adds quantity.
- Sold (`2`) and Waste (`4`) subtract quantity.
- On Hold (`3`) contributes zero.

| Column | Type | Description |
|---|---|---|
| `snapshot_date_key` | `NUMBER` | FK to `dim_date_calendar`. Part of the grain. |
| `product_key` | `VARCHAR` | FK to `dim_product`. Part of the grain. |
| `units_in_stock` | `NUMBER` | Running stock balance at the end of the snapshot date. **Semi-additive.** |
| `reorder_level` | `NUMBER` | Reorder threshold from `dim_product`. |
| `target_level` | `NUMBER` | Target stock level from `dim_product`. |
| `minimum_reorder_quantity` | `NUMBER` | Minimum reorder quantity from `dim_product`. |
| `discontinued` | `BOOLEAN` | Whether the product is discontinued. |
| `is_below_reorder` | `BOOLEAN` | True when `units_in_stock <= reorder_level`. |
| `is_at_target` | `BOOLEAN` | True when `units_in_stock >= target_level`. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Load timestamp. |

## 7. OBT Models

OBTs are views in `ANALYTICS_DB.MARTS`. They are flat, dashboard-ready joins of the
facts and conformed dimensions.

### 7.1 `obt_sales_overview`

**Grain:** one row per order line. Used by the Sales Overview dashboard tab.

| Column | Type | Description |
|---|---|---|
| `order_line_id` | `NUMBER` | Primary key, inherited from `fct_sales_transaction`. |
| `order_number` | `NUMBER` | Order id. |
| `order_date` | `DATE` | Order date. |
| `quantity` | `NUMBER` | Units sold on the line. |
| `unit_price` | `NUMBER` | Price per unit at time of sale. |
| `discount` | `FLOAT` | Discount rate, 0-1. |
| `gross_amount` | `NUMBER(38,9)` | Sales before discount. |
| `net_amount` | `NUMBER(38,9)` | Sales after discount. |
| `customer_company` | `VARCHAR` | Customer company name. |
| `customer_contact` | `VARCHAR` | Customer contact name. |
| `customer_city` | `VARCHAR` | Customer city. |
| `customer_state` | `VARCHAR` | Customer state or province. |
| `customer_country` | `VARCHAR` | Customer country or region. |
| `customer_email` | `VARCHAR` | Customer email. |
| `employee_name` | `VARCHAR` | Employee full name. |
| `employee_title` | `VARCHAR` | Employee job title. |
| `employee_city` | `VARCHAR` | Employee city. |
| `employee_country` | `VARCHAR` | Employee country or region. |
| `shipper_company` | `VARCHAR` | Shipper company name. |
| `shipper_contact` | `VARCHAR` | Shipper contact name. |
| `product_code` | `VARCHAR` | Product code. |
| `product_name` | `VARCHAR` | Product name. |
| `product_category` | `VARCHAR` | Product category. |
| `standard_cost` | `NUMBER` | Product standard cost. |
| `list_price` | `NUMBER` | Product list price. |
| `product_discontinued` | `BOOLEAN` | Whether the product is discontinued. |
| `order_year` | `NUMBER` | Order year. |
| `order_month` | `NUMBER` | Order month, 1-12. |
| `order_quarter` | `NUMBER` | Order quarter, 1-4. |
| `order_iso_week` | `NUMBER` | Order ISO week. |
| `order_day_name` | `VARCHAR` | Order day name. |
| `order_is_weekend` | `BOOLEAN` | Whether the order date is a weekend. |
| `order_is_holiday` | `BOOLEAN` | Whether the order date is a US federal holiday. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Fact load timestamp. |

### 7.2 `obt_product_inventory`

**Grain:** one row per product per snapshot date. Used by the Product Inventory
dashboard tab.

| Column | Type | Description |
|---|---|---|
| `snapshot_date_key` | `NUMBER` | FK to `dim_date_calendar`. |
| `units_in_stock` | `NUMBER` | Running stock balance. **Semi-additive.** |
| `reorder_level` | `NUMBER` | Reorder threshold from the fact. |
| `target_level` | `NUMBER` | Target stock level from the fact. |
| `minimum_reorder_quantity` | `NUMBER` | Minimum reorder quantity. |
| `discontinued` | `BOOLEAN` | Whether the product is discontinued. |
| `is_below_reorder` | `BOOLEAN` | True when stock is at or below the reorder level. |
| `is_at_target` | `BOOLEAN` | True when stock is at or above the target level. |
| `product_id` | `NUMBER` | Natural product key. |
| `product_code` | `VARCHAR` | Product code. |
| `product_name` | `VARCHAR` | Product name. |
| `product_category` | `VARCHAR` | Product category. |
| `quantity_per_unit` | `VARCHAR` | Package size description. |
| `standard_cost` | `NUMBER` | Product standard cost. |
| `list_price` | `NUMBER` | Product list price. |
| `product_target_level` | `NUMBER` | Target level from `dim_product`. |
| `product_reorder_level` | `NUMBER` | Reorder level from `dim_product`. |
| `snapshot_year` | `NUMBER` | Snapshot year. |
| `snapshot_month` | `NUMBER` | Snapshot month, 1-12. |
| `snapshot_quarter` | `NUMBER` | Snapshot quarter, 1-4. |
| `snapshot_iso_week` | `NUMBER` | Snapshot ISO week. |
| `snapshot_day_name` | `VARCHAR` | Snapshot day name. |
| `snapshot_is_weekend` | `BOOLEAN` | Whether the snapshot date is a weekend. |
| `snapshot_is_holiday` | `BOOLEAN` | Whether the snapshot date is a US federal holiday. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Fact load timestamp. |

### 7.3 `obt_customer_reporting`

**Grain:** one row per customer. Aggregates sales and order lifecycle metrics to the
customer level for customer health, retention, and lifetime-value reporting.

| Column | Type | Description |
|---|---|---|
| `customer_key` | `VARCHAR` | Surrogate key. Primary key. |
| `customer_id` | `NUMBER` | Natural customer key. |
| `company_name` | `VARCHAR` | Customer company name. |
| `contact_full_name` | `VARCHAR` | Customer contact name. |
| `contact_job_title` | `VARCHAR` | Contact job title. |
| `email_address` | `VARCHAR` | Customer email. |
| `business_phone` | `VARCHAR` | Business phone. |
| `mobile_phone` | `VARCHAR` | Mobile phone. |
| `address` | `VARCHAR` | Street address. |
| `city` | `VARCHAR` | City. |
| `state_province` | `VARCHAR` | State or province. |
| `zip_postal_code` | `VARCHAR` | ZIP or postal code. |
| `country_region` | `VARCHAR` | Country or region. |
| `web_page` | `VARCHAR` | Web page URL. |
| `total_gross_sales` | `NUMBER(38,9)` | Lifetime gross sales. |
| `total_net_sales` | `NUMBER(38,9)` | Lifetime net sales. |
| `total_units_sold` | `NUMBER` | Lifetime units sold. |
| `order_count` | `NUMBER` | Distinct orders placed. |
| `first_order_date` | `DATE` | First order date. |
| `last_order_date` | `DATE` | Most recent order date. |
| `avg_order_value` | `NUMBER(38,9)` | Average net amount per order line. See the metric caveat below. |
| `late_order_count` | `NUMBER` | Number of late orders. |
| `shipped_order_count` | `NUMBER` | Number of shipped orders. |
| `avg_days_to_ship` | `NUMBER` | Average days from order to ship. |
| `avg_days_late` | `NUMBER` | Average days late on shipped orders. |
| `late_ship_rate` | `FLOAT` | `late_order_count / shipped_order_count`, 0-1. |
| `days_since_last_order` | `NUMBER` | Days since the customer's most recent order. |
| `_loaded_at` | `TIMESTAMP_NTZ` | Load timestamp. |

## 8. Snapshots

Type 2 history is captured by dbt snapshots in `ANALYTICS_DB.SNAPSHOTS`. The
dimensions in `ANALYTICS_DB.MARTS` remain Type 1; use the snapshots when change
history is required.

| Snapshot | Unique key | Strategy | Updated at | Hard deletes |
|---|---|---|---|---|
| `customer_scd_t2` | `id` | `timestamp` | `modified_at` | Invalidated |
| `products_scd_t2` | `id` | `timestamp` | `modified_at` | Invalidated |

Each snapshot contains all staging columns plus the standard dbt snapshot columns:

| Column | Description |
|---|---|
| `dbt_scd_id` | Unique identifier for the snapshot row. |
| `dbt_updated_at` | Timestamp of the source row when it was captured. |
| `dbt_valid_from` | Start of the row's validity window. |
| `dbt_valid_to` | End of the validity window; null for the current row. |

The `scd_integrity` test in `dbt_modeling/tests/` is written for a Type 2 dimension
with `valid_from`/`valid_to` columns. It does not apply to the current Type 1
`dim_customer`; apply it to the snapshot or to a future Type 2 dimension.

## 9. Metric Definitions

| Metric | Definition | Notes |
|---|---|---|
| Gross sales | `quantity * unit_price` | Before discount. Additive. |
| Net sales | `quantity * unit_price * (1 - discount)` | After discount. Additive. |
| Discount rate | `discount`, 0-1 | Stored on the order line. |
| Units sold | `sum(quantity)` | Additive. |
| Order count | `count(distinct order_number)` | Distinct orders, not lines. |
| Average order value | `avg(net_amount)` per order line | This is average line value, not average order value. Use `sum(net_amount) / count(distinct order_number)` for true AOV. |
| Days to ship | `datediff(day, order_date, shipped_date)` | Null until shipped. |
| Days late | `datediff(day, coalesce(due_date, order_date), shipped_date)` | Positive means late. |
| Is late | `shipped_date > required_date` | Requires both dates. |
| Late ship rate | `late_order_count / shipped_order_count` | 0 when no orders shipped. |
| Units in stock | Running sum of purchased minus sold/waste | Semi-additive: sum across products, not across dates. |
| Below reorder | `units_in_stock <= reorder_level` | Inventory health flag. |
| At target | `units_in_stock >= target_level` | Inventory health flag. |

## 10. Data Quality Tests

| Test | Scope | Severity | Purpose |
|---|---|---|---|
| Source freshness | Raw sources | Warn after 12h, error after 24h | Detect stale ingestion. |
| `unique`, `not_null` | Staging keys | Warn | Surface duplicates and missing keys without blocking the pipeline. |
| `accepted_values` | Status codes, categories | Warn | Detect unexpected source values. |
| `relationships` | Staging and fact foreign keys | Warn or error | Detect broken references. |
| Range tests | Quantity, discount, net amount | Warn | Detect impossible values. |
| Model contracts | Mart models | Error | Fail the build when a column name or type changes unexpectedly. |
| `unique_combination_of_columns` | Inventory fact and OBT | Error | Enforce the declared grain. |
| `expect_row_values_to_have_recent_data` | Facts | Warn | Detect stale fact data. |
| `revenue_reconciliation` | Staging vs. sales fact | Error | Catch dropped or duplicated revenue rows. |
| `orphan_facts` | Sales fact unknown members | Error above 50 rows | Catch dimension load failures. |
| `scd_integrity` | Type 2 dimensions | Error | Detect overlapping validity windows; currently applies to the snapshot design, not the Type 1 dimension. |

## 11. Regenerating Documentation

```bash
cd dbt_modeling
dbt docs generate
dbt docs serve
```

The generated site includes the full model and column descriptions from the
`schema.yml` files, the source definitions, the tests, and the lineage graph. This
document is the human-readable companion to that site.

## Related Documentation

- [Architecture](architecture.md)
- [Cost Analysis](cost_analysis.md)
- [Project README](../README.md)
