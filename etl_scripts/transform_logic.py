import pandas as pd

def calculate_total_order_value(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates total_order_value as item_price * quantity.
    Returns a copy of the dataframe with the new column.
    """
    df_copy = df.copy()
    if df_copy.empty:
        df_copy['total_order_value'] = pd.Series(dtype='float64')
        return df_copy
    
    # Calculate order values
    df_copy['total_order_value'] = df_copy['item_price'] * df_copy['quantity']
    
    # Round to 2 decimal places to match DECIMAL(10,2)
    df_copy['total_order_value'] = df_copy['total_order_value'].round(2)
    
    return df_copy
