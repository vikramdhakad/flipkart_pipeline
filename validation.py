import pandas as pd
from logging_config import get_logger

logger = get_logger(__name__)

class Validation:
    def __init__(self,df):
        self.df = df
    
    def check_columns(self,expected_schema):
        for col, dtype in expected_schema.items():
            if col not in self.df.columns:
                logger.warning(f"Missing this column: {col}")
                continue
            if not pd.api.types.is_dtype_equal(self.df[col].dtype, dtype):
                logger.warning(f"{col} dtype mismatch")

            logger.info("Pass validation of column missing")
    
    def unexpected_values(self):
        if (self.df['price'] < 1).any():
            self.df['price'] = 0
            logger.warning(f"Invaild price detected")
        
        # if (len(self.df['product']) <= 1).any():
        if self.df['product'].str.len().le(1).any():
            logger.warning(f"Invaild product name detected")
        
        if self.df['Timestamp'].isna().any():
            logger.warning("Missing timestamp detected")
        
        # if (len(len(self.df['Timestamp'])) <= 1).any():
        #     raise Exception(f"Invaild product name detected")
        
        logger.info("Column values validation passed")