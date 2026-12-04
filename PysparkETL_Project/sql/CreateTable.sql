CREATE DATABASE IF NOT EXISTS retail_db;
USE retail_db;

-- 1. Customer staging table
CREATE TABLE IF NOT EXISTS stg_customer (
    customer_id VARCHAR(50),
    name VARCHAR(255),
    city VARCHAR(100),
    load_date VARCHAR(50),
    batch_id VARCHAR(100)
);

-- 2. Product staging table
CREATE TABLE IF NOT EXISTS stg_product (
    product_id VARCHAR(50),
    product_name VARCHAR(255),
    price VARCHAR(50),
    batch_id VARCHAR(100)
);

-- 3. Orders staging table
CREATE TABLE IF NOT EXISTS stg_orders (
    order_id VARCHAR(50),
    customer_id VARCHAR(50),
    product_id VARCHAR(50),
    quantity VARCHAR(50),
    order_date VARCHAR(50),
    amount VARCHAR(50),
    batch_id VARCHAR(100)
);

-- 4. Payment staging table
CREATE TABLE IF NOT EXISTS stg_payment (
    payment_id VARCHAR(50),
    order_id VARCHAR(50),
    payment_method VARCHAR(100),
    payment_status VARCHAR(50),
    payment_date VARCHAR(50),
    amount VARCHAR(50),
    batch_id VARCHAR(100)
);

-- 5. Shipment staging table
CREATE TABLE IF NOT EXISTS stg_shipment (
    shipment_id VARCHAR(50),
    order_id VARCHAR(50),
    shipment_status VARCHAR(100),
    shipment_date VARCHAR(50),
    delivery_date VARCHAR(50),
    batch_id VARCHAR(100)
);

-- 6. Inventory staging table
CREATE TABLE IF NOT EXISTS stg_inventory (
    product_id VARCHAR(50),
    stock_quantity VARCHAR(50),
    warehouse_id VARCHAR(50),
    last_updated VARCHAR(50),
    batch_id VARCHAR(100)
);

   

-- 1. Transformed Customer Table
CREATE TABLE IF NOT EXISTS trans_customer(
    customer_id INT,
    name VARCHAR(255),
    city VARCHAR(100),
    load_date DATE
);


-- 2. Transformed Product Table
CREATE TABLE IF NOT EXISTS trans_product (
    product_id INT,
    product_name VARCHAR(255),
    price DECIMAL(12,2)
);

-- 3. Transformed Orders Table
CREATE TABLE IF NOT EXISTS trans_orders (
    order_id INT,
    customer_id INT,
    product_id INT,
    quantity INT,
    order_date DATE,
    amount DECIMAL(12,2)
);

-- 4. Transformed Payment Table
CREATE TABLE IF NOT EXISTS trans_payment (
    payment_id INT,
    order_id INT,
    payment_method VARCHAR(100),
    payment_status VARCHAR(50),
    payment_date DATE,
    amount DECIMAL(12,2)
);

-- 5. Transformed Shipment Table
CREATE TABLE IF NOT EXISTS trans_shipment (
    shipment_id INT,
    order_id INT,
    shipment_status VARCHAR(100),
    shipment_date DATE,
    delivery_date DATE
);


-- 6. Transformed Inventory Table
CREATE TABLE IF NOT EXISTS trans_inventory (
    product_id INT,
    stock_quantity INT,
    warehouse_id VARCHAR(50),
    last_updated DATE
);


-- 1. Final Customer Dimension
CREATE TABLE IF NOT EXISTS customer_dim (
    customer_id INT PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    city VARCHAR(100),
    load_date DATE
);

-- 2. Final Product Dimension
CREATE TABLE IF NOT EXISTS product_dim (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    price DECIMAL(12,2) NOT NULL
);

-- 3. Final Sales Fact
CREATE TABLE IF NOT EXISTS sales_fact (
    order_id INT PRIMARY KEY,
    customer_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    order_date DATE,
    amount DECIMAL(12,2) NOT NULL,
    FOREIGN KEY (customer_id)
        REFERENCES customer_dim(customer_id),
    FOREIGN KEY (product_id)
        REFERENCES product_dim(product_id)
);


-- 4. Final Payment Fact
CREATE TABLE IF NOT EXISTS payment_fact (
    payment_id INT PRIMARY KEY,
    order_id INT NOT NULL,
    payment_method VARCHAR(100),
    payment_status VARCHAR(50),
    payment_date DATE,
    amount DECIMAL(12,2),
    FOREIGN KEY (order_id)
        REFERENCES sales_fact(order_id)
);

-- 5. Final Shipment Fact
CREATE TABLE IF NOT EXISTS shipment_fact (
    shipment_id INT PRIMARY KEY,
    order_id INT NOT NULL,
    shipment_status VARCHAR(100),
    shipment_date DATE,
    delivery_date DATE,
    FOREIGN KEY (order_id)
        REFERENCES sales_fact(order_id)
);

-- 6. Final Inventory Fact
CREATE TABLE IF NOT EXISTS inventory_fact (
    product_id INT NOT NULL,
    warehouse_id VARCHAR(50) NOT NULL,
    stock_quantity INT NOT NULL,
    last_updated DATE,
    PRIMARY KEY (product_id, warehouse_id),
    FOREIGN KEY (product_id)
          REFERENCES product_dim(product_id)

);