import sys
import os
import pandas as pd
import json
import pytest

# Add project root to python path to run tests
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl_scripts.data_validation import validate_orders

def test_validate_orders_all_valid():
    data = {
        'order_id': ['ORD-001', 'ORD-002'],
        'customer_id': ['CUST-001', 'CUST-002'],
        'product_name': ['Mouse', 'Keyboard'],
        'item_price': [12.50, 45.00],
        'quantity': [2, 1],
        'order_date': ['2023-10-01 10:00:00', '2023-10-01 11:30:00']
    }
    df = pd.DataFrame(data)
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 2
    assert len(invalid_df) == 0
    assert valid_df.loc[0, 'item_price'] == 12.50
    assert valid_df.loc[0, 'quantity'] == 2
    assert isinstance(valid_df.loc[0, 'order_date'], pd.Timestamp)

def test_validate_orders_invalid_price():
    data = {
        'order_id': ['ORD-001', 'ORD-002', 'ORD-003'],
        'customer_id': ['CUST-001', 'CUST-002', 'CUST-003'],
        'product_name': ['Mouse', 'Keyboard', 'Laptop'],
        'item_price': [-5.00, 0.00, None], # Invalid prices
        'quantity': [1, 2, 1],
        'order_date': ['2023-10-01 10:00:00', '2023-10-01 10:00:00', '2023-10-01 10:00:00']
    }
    df = pd.DataFrame(data)
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 0
    assert len(invalid_df) == 3
    
    # Assert errors
    assert "item_price must be a positive numeric value (> 0)" in invalid_df.loc[0, 'error_message']
    assert "item_price must be a positive numeric value (> 0)" in invalid_df.loc[1, 'error_message']
    assert "item_price must not be null" in invalid_df.loc[2, 'error_message']

def test_validate_orders_invalid_quantity():
    data = {
        'order_id': ['ORD-001', 'ORD-002', 'ORD-003', 'ORD-004'],
        'customer_id': ['CUST-001', 'CUST-002', 'CUST-003', 'CUST-004'],
        'product_name': ['Mouse', 'Keyboard', 'Laptop', 'Screen'],
        'item_price': [10.00, 20.00, 30.00, 40.00],
        'quantity': [-1, 0, 1.5, None], # Invalid quantities (negative, zero, decimal, null)
        'order_date': ['2023-10-01 10:00:00', '2023-10-01 10:00:00', '2023-10-01 10:00:00', '2023-10-01 10:00:00']
    }
    df = pd.DataFrame(data)
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 0
    assert len(invalid_df) == 4
    
    assert "quantity must be a positive numeric integer (> 0)" in invalid_df.loc[0, 'error_message']
    assert "quantity must be a positive numeric integer (> 0)" in invalid_df.loc[1, 'error_message']
    assert "quantity must be a positive numeric integer (> 0)" in invalid_df.loc[2, 'error_message']
    assert "quantity must not be null" in invalid_df.loc[3, 'error_message']

def test_validate_orders_invalid_order_id():
    data = {
        'order_id': [None, '', 'ORD-DUP__DUP__0', 'ORD-DUP__DUP__1'], # Null, empty, duplicates
        'customer_id': ['CUST-001', 'CUST-002', 'CUST-003', 'CUST-004'],
        'product_name': ['Mouse', 'Keyboard', 'Laptop', 'Screen'],
        'item_price': [10.00, 20.00, 30.00, 40.00],
        'quantity': [1, 1, 1, 1],
        'order_date': ['2023-10-01 10:00:00', '2023-10-01 10:00:00', '2023-10-01 10:00:00', '2023-10-01 10:00:00']
    }
    df = pd.DataFrame(data)
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 0
    assert len(invalid_df) == 4
    
    assert "order_id must not be null" in invalid_df.loc[0, 'error_message']
    assert "order_id must not be null" in invalid_df.loc[1, 'error_message']
    assert "duplicate within the batch" in invalid_df.loc[2, 'error_message']
    assert "duplicate within the batch" in invalid_df.loc[3, 'error_message']
    
    # Check JSON formatting for duplicates (should strip __DUP__ suffix in the output representation)
    source_data_dup = json.loads(invalid_df.loc[2, 'source_data'])
    assert source_data_dup['order_id'] == 'ORD-DUP'

def test_validate_orders_invalid_date():
    data = {
        'order_id': ['ORD-001', 'ORD-002'],
        'customer_id': ['CUST-001', 'CUST-002'],
        'product_name': ['Mouse', 'Keyboard'],
        'item_price': [10.00, 20.00],
        'quantity': [1, 1],
        'order_date': [None, 'not-a-parseable-date']
    }
    df = pd.DataFrame(data)
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 0
    assert len(invalid_df) == 2
    
    assert "order_date must not be null" in invalid_df.loc[0, 'error_message']
    assert "order_date must be a parseable and valid datetime format" in invalid_df.loc[1, 'error_message']

def test_validate_orders_empty():
    df = pd.DataFrame(columns=['order_id', 'customer_id', 'product_name', 'item_price', 'quantity', 'order_date'])
    valid_df, invalid_df = validate_orders(df)
    
    assert len(valid_df) == 0
    assert len(invalid_df) == 0
