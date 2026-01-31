-- Create staging table for streaming data
CREATE TABLE IF NOT EXISTS staging_sales (
    event_id INT,
    product VARCHAR(255),
    quantity INT,
    price DOUBLE PRECISION,
    total_amount DOUBLE PRECISION
);

-- Create fact table for batch data
CREATE TABLE IF NOT EXISTS fact_sales (
    order_id INT PRIMARY KEY,
    product VARCHAR(255),
    quantity INT,
    price DOUBLE PRECISION,
    total_amount DOUBLE PRECISION
);
