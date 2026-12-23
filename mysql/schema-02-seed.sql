USE cdc_db;

INSERT INTO users (user, email) VALUES
  ('Eyal', 'eyal@gmail.com'),
  ('Dvora', 'dvora@gmail.com'),
  ('Bob', 'Bob@walla.com');

INSERT INTO orders (user_id, amount, status) VALUES
  (1, 99.90, 'pending'),
  (2, 1.5, 'paid'),
  (3, 100.1, 'shipped');
