import os
import csv
import random
from datetime import datetime, timedelta

def generate_mock_data():
    output_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'data', 'raw_orders')
    os.makedirs(output_dir, exist_ok=True)
    
    start_date = datetime(2023, 10, 1)
    
    products = [
        "Wireless Mouse", "Mechanical Keyboard", "USB-C Hub", "32-inch Monitor",
        "Noise Cancelling Headphones", "Bluetooth Speaker", "HD Webcam", "Ergonomic Office Chair",
        "External SSD 1TB", "Laptop Stand"
    ]
    
    for day in range(5):
        current_date = start_date + timedelta(days=day)
        date_str = current_date.strftime("%Y%m%d")
        file_path = os.path.join(output_dir, f"orders_{date_str}.csv")
        
        # Determine day's transactions
        records = []
        
        # Base templates for records
        # Generate 10-15 rows per day
        num_rows = random.randint(10, 15)
        for i in range(num_rows):
            order_num = day * 100 + i + 1000
            order_id = f"ORD-{date_str}-{order_num}"
            customer_id = f"CUST-{random.randint(100, 999)}"
            product = random.choice(products)
            price = round(random.uniform(10.0, 500.0), 2)
            qty = random.randint(1, 5)
            # Add some time jitter
            order_time = current_date + timedelta(hours=random.randint(8, 22), minutes=random.randint(0, 59))
            order_date_str = order_time.strftime("%Y-%m-%d %H:%M:%S")
            
            records.append({
                'order_id': order_id,
                'customer_id': customer_id,
                'product_name': product,
                'item_price': price,
                'quantity': qty,
                'order_date': order_date_str
            })
            
        # Intentionally inject bad data based on the day
        if day == 0:
            # Day 1: negative price and negative quantity
            records.append({
                'order_id': f"ORD-{date_str}-BAD1",
                'customer_id': "CUST-999",
                'product_name': "Broken Mouse",
                'item_price': -12.50, # Bad price
                'quantity': 1,
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
            records.append({
                'order_id': f"ORD-{date_str}-BAD2",
                'customer_id': "CUST-999",
                'product_name': "Invisible Keyboard",
                'item_price': 45.00,
                'quantity': -2, # Bad quantity
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
        elif day == 1:
            # Day 2: null order_id
            records.append({
                'order_id': '', # Bad order_id
                'customer_id': "CUST-888",
                'product_name': "Secret Item",
                'item_price': 199.99,
                'quantity': 1,
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
        elif day == 2:
            # Day 3: unparseable date and duplicate order_id within batch
            records.append({
                'order_id': f"ORD-{date_str}-BAD3",
                'customer_id': "CUST-777",
                'product_name': "Time Machine",
                'item_price': 2999.00,
                'quantity': 1,
                'order_date': "not-a-valid-date-format" # Bad date
            })
            # Add a duplicate
            dup_id = f"ORD-{date_str}-DUP"
            records.append({
                'order_id': dup_id,
                'customer_id': "CUST-111",
                'product_name': "Duplicate Product 1",
                'item_price': 50.00,
                'quantity': 1,
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
            records.append({
                'order_id': dup_id, # Duplicate ID
                'customer_id': "CUST-111",
                'product_name': "Duplicate Product 2",
                'item_price': 50.00,
                'quantity': 1,
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
        elif day == 3:
            # Day 4: zero price and quantity as string
            records.append({
                'order_id': f"ORD-{date_str}-BAD4",
                'customer_id': "CUST-666",
                'product_name': "Free Item",
                'item_price': 0.00, # Bad price (must be > 0)
                'quantity': 2,
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
            records.append({
                'order_id': f"ORD-{date_str}-BAD5",
                'customer_id': "CUST-666",
                'product_name': "Invalid Quantity String",
                'item_price': 100.00,
                'quantity': "two", # Bad quantity
                'order_date': current_date.strftime("%Y-%m-%d %H:%M:%S")
            })
        elif day == 4:
            # Day 5: combination of multiple issues
            records.append({
                'order_id': None, # Null order_id
                'customer_id': "CUST-555",
                'product_name': "Null ID Item",
                'item_price': -5.00, # Also negative price
                'quantity': 0, # Also zero quantity
                'order_date': "bad-date" # Also bad date
            })
            
        # Write to CSV
        with open(file_path, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['order_id', 'customer_id', 'product_name', 'item_price', 'quantity', 'order_date'])
            writer.writeheader()
            for r in records:
                writer.writerow(r)
                
        print(f"Generated {len(records)} records in {file_path}")

if __name__ == "__main__":
    generate_mock_data()
