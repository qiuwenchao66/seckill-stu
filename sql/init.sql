-- seckill database initialization
CREATE DATABASE IF NOT EXISTS seckill DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE seckill;

-- product table
DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_product;

CREATE TABLE t_product
(
    id          BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT 'product id',
    name        VARCHAR(255)   NOT NULL COMMENT 'product name',
    description VARCHAR(1000) COMMENT 'product description',
    price       DECIMAL(10, 2) NOT NULL COMMENT 'price',
    stock       INT            NOT NULL COMMENT 'stock quantity',
    create_time DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE = InnoDB COMMENT 'product table';

-- order table
CREATE TABLE t_order
(
    id          BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT 'order id',
    user_id     BIGINT         NOT NULL COMMENT 'user id',
    product_id  BIGINT         NOT NULL COMMENT 'product id',
    quantity    INT            NOT NULL DEFAULT 1 COMMENT 'quantity',
    total_price DECIMAL(10, 2) NOT NULL COMMENT 'total price',
    status      TINYINT        NOT NULL DEFAULT 0 COMMENT '0=pending 1=paid 2=cancelled',
    create_time DATETIME       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE INDEX uk_user_product (user_id, product_id)
) ENGINE = InnoDB COMMENT 'order table';

-- test data
INSERT INTO t_product (name, description, price, stock)
VALUES ('iPhone 16', 'Apple iPhone 16 256GB', 6999.00, 100),
       ('MacBook Pro', 'Apple MacBook Pro 16-inch M4', 19999.00, 50),
       ('AirPods Pro', 'Apple AirPods Pro 3rd Gen', 1899.00, 200);
