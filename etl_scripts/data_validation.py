import pandas as pd
import json
from datetime import datetime, timezone

def validate_orders(df: pd.DataFrame) -> (pd.DataFrame, pd.DataFrame):
    """
    Validates order data based on the following business rules:
    1. order_id must not be null and must be unique within the batch.
    2. item_price must be a positive numeric value (> 0).
    3. quantity must be a positive numeric integer (> 0).
    4. order_date must be a parseable and valid datetime format.

    Returns:
        valid_df (pd.DataFrame): DataFrame containing valid records.
        invalid_df (pd.DataFrame): DataFrame containing invalid records formatted for error_records table.
    """
    valid_rows = []
    invalid_rows = []
    
    if df.empty:
        return pd.DataFrame(columns=df.columns), pd.DataFrame(columns=['source_data', 'error_message', 'detected_at'])
    
    # Identify duplicate order_ids in the batch (excluding nulls and staging placeholders)
    non_null_order_ids = df['order_id'].dropna()
    string_order_ids = non_null_order_ids.astype(str).str.strip()
    
    # Filter out missing staging identifiers from standard uniqueness check
    clean_ids_for_dup = string_order_ids[~string_order_ids.str.startswith('__MISSING_ID_STAGING__')]
    
    # A duplicate occurs if the clean ID (after removing duplicate suffix) matches another
    base_ids = clean_ids_for_dup.apply(lambda x: x.split('__DUP__')[0] if '__DUP__' in x else x)
    duplicate_base_ids = set(base_ids[base_ids.duplicated()])
    
    for _, row in df.iterrows():
        errors = []
        oid = row.get('order_id')
        oid_str = str(oid).strip() if not pd.isnull(oid) else ''
        
        # Rule 1: order_id must not be null and must be unique within the batch
        is_missing = pd.isnull(oid) or oid_str == '' or oid_str.startswith('__MISSING_ID_STAGING__')
        is_duplicate = False
        
        if not is_missing:
            base_id = oid_str.split('__DUP__')[0] if '__DUP__' in oid_str else oid_str
            if base_id in duplicate_base_ids or '__DUP__' in oid_str:
                is_duplicate = True
                
        if is_missing:
            errors.append("order_id must not be null")
        elif is_duplicate:
            base_id = oid_str.split('__DUP__')[0] if '__DUP__' in oid_str else oid_str
            errors.append(f"order_id '{base_id}' is duplicate within the batch")
        
        # Rule 2: item_price must be a positive numeric value (> 0)
        price = row.get('item_price')
        if pd.isnull(price):
            errors.append("item_price must not be null")
        else:
            try:
                price_val = float(price)
                if price_val <= 0:
                    errors.append("item_price must be a positive numeric value (> 0)")
            except (ValueError, TypeError):
                errors.append("item_price is not a valid number")
        
        # Rule 3: quantity must be a positive numeric integer (> 0)
        qty = row.get('quantity')
        if pd.isnull(qty):
            errors.append("quantity must not be null")
        else:
            try:
                qty_val = float(qty)
                if not qty_val.is_integer() or qty_val <= 0:
                    errors.append("quantity must be a positive numeric integer (> 0)")
            except (ValueError, TypeError):
                errors.append("quantity is not a valid integer")
        
        # Rule 4: order_date must be a parseable and valid datetime format
        odate = row.get('order_date')
        if pd.isnull(odate):
            errors.append("order_date must not be null")
        else:
            if isinstance(odate, pd.Timestamp):
                if pd.isnull(odate):
                    errors.append("order_date is null or invalid")
            else:
                try:
                    pd.to_datetime(odate)
                except (ValueError, TypeError):
                    errors.append("order_date must be a parseable and valid datetime format")
        
        # Build raw dict for serialization, resetting staging placeholders for output integrity
        raw_dict = row.to_dict()
        raw_dict['staged_order_id'] = oid
        
        if is_missing:
            raw_dict['order_id'] = None
        elif '__DUP__' in oid_str:
            raw_dict['order_id'] = oid_str.split('__DUP__')[0]
            
        for k, v in raw_dict.items():
            if isinstance(v, pd.Timestamp):
                raw_dict[k] = str(v)
            elif pd.isnull(v):
                raw_dict[k] = None
        
        if errors:
            invalid_rows.append({
                'source_data': json.dumps(raw_dict),
                'error_message': "; ".join(errors),
                'detected_at': datetime.now(timezone.utc).replace(tzinfo=None)
            })
        else:
            # Normalize and cast valid datatypes
            row_clean = row.copy()
            row_clean['order_id'] = oid_str # Since it passed, it won't have DUP or MISSING
            row_clean['item_price'] = float(price)
            row_clean['quantity'] = int(float(qty))
            row_clean['order_date'] = pd.to_datetime(odate)
            valid_rows.append(row_clean)
            
    if valid_rows:
        valid_df = pd.DataFrame(valid_rows)
        valid_df['order_date'] = pd.to_datetime(valid_df['order_date'])
    else:
        valid_df = pd.DataFrame(columns=df.columns)
        
    if invalid_rows:
        invalid_df = pd.DataFrame(invalid_rows)
        invalid_df['detected_at'] = pd.to_datetime(invalid_df['detected_at'])
    else:
        invalid_df = pd.DataFrame(columns=['source_data', 'error_message', 'detected_at'])
        
    return valid_df, invalid_df
