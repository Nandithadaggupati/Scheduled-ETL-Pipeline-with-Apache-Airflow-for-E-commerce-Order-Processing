import sys
import os
import pandas as pd
import pytest

# Add project root to python path to run tests
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl_scripts.transform_logic import calculate_total_order_value

def test_calculate_total_order_value():
    # Test valid calculations
    data = {
        'order_id': ['ORD-001', 'ORD-002', 'ORD-003'],
        'item_price': [10.50, 20.00, 99.99],
        'quantity': [2, 5, 1]
    }
    df = pd.DataFrame(data)
    result_df = calculate_total_order_value(df)
    
    assert 'total_order_value' in result_df.columns
    assert result_df.loc[0, 'total_order_value'] == 21.00
    assert result_df.loc[1, 'total_order_value'] == 100.00
    assert result_df.loc[2, 'total_order_value'] == 99.99

def test_calculate_total_order_value_rounding():
    # Test rounding decimal places
    data = {
        'order_id': ['ORD-004'],
        'item_price': [10.333],
        'quantity': [3]
    }
    df = pd.DataFrame(data)
    result_df = calculate_total_order_value(df)
    
    assert result_df.loc[0, 'total_order_value'] == 31.00 # 10.333 * 3 = 30.999 rounded to 2 decimal places is 31.00

def test_calculate_total_order_value_empty():
    # Test empty dataframe
    df = pd.DataFrame(columns=['order_id', 'item_price', 'quantity'])
    result_df = calculate_total_order_value(df)
    
    assert 'total_order_value' in result_df.columns
    assert len(result_df) == 0
