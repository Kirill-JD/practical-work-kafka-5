WITH generated_users AS (
INSERT INTO users (name, email)
SELECT
    'User_' || i || '_' || substring('abcdefghijklmnopqrstuvwxyz', (random()*26)::int + 1, 1),
    'user_' || i || '@example.com'
FROM generate_series(1, 9000000) AS i
    RETURNING id
)
INSERT INTO orders (user_id, product_name, quantity)
SELECT u.id,
       'Product_' || (1 + (random() * 10)::int),
       1 + (random() * 5)::int
FROM generated_users u;