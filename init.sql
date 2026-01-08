CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    address TEXT,
    telephone VARCHAR(20),
    email VARCHAR(100)
);

CREATE TABLE books (
    id SERIAL PRIMARY KEY,
    book_name VARCHAR(200),
    price DECIMAL(10,2),
    buying_date DATE,
    selling_date DATE
);

INSERT INTO users (name, address, telephone, email) VALUES
('John Doe', '123 Main St, Bengaluru', '9876543210', 'john@example.com'),
('Jane Smith', '456 Oak Ave', '9876543211', 'jane@example.com');

INSERT INTO books (book_name, price, buying_date, selling_date) VALUES
('Python Guide', 29.99, '2025-01-01', NULL),
('Docker Deep Dive', 39.99, '2025-01-15', '2025-06-01');
