CREATE TABLE sales_report (
    country text,
    total_revenue numeric(28, 8),
    total_orders bigint
);

CREATE TABLE sales_report_copy (LIKE sales_report);
