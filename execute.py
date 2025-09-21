# main.py

import sys
import os
import pandas as pd
import logging
from datetime import datetime, timedelta

# Add parent directory to sys.path to allow imports from config and data_ingestion
#sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
#current_dir = os.path.dirname(os.path.abspath(__file__))
#project_root = os.path.abspath(os.path.join(current_dir, '..'))
#sys.path.append(project_root)

#print(f"Current Directory: {current_dir}")
#print(f"Project Root: {project_root}")  
# Import modules from the data_ingestion package
from data_ingestion.nse_data_extract import NSEDataFetcher
from data_ingestion.snowflake_loader import SnowflakeLoader

# Import configuration
from config.snowflake_config import snowflake_connection_params, SNOWFLAKE_TABLE_NAME

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def execute():
    """
    Main function to fetch Nifty 50 data and load into Snowflake.
    """
    logging.info("Starting Nifty 50 data ingestion process.")

    # --- 1. Define Date Range ---
    end_date = datetime.today().strftime('%Y-%m-%d')
    start_date = (datetime.today() - timedelta(days=365)).strftime('%Y-%m-%d') # Last 1 year of data
    logging.info(f"Fetching data for period: {start_date} to {end_date}")

    # --- 2. Initialize Data Fetcher ---
    fetcher = NSEDataFetcher()

    # --- 3. Get Nifty 50 Tickers ---
    nifty_tickers = fetcher.get_nifty_50_tickers()
    if not nifty_tickers:
        logging.error("Failed to get Nifty 50 tickers. Exiting.")
        return

    # --- 4. Fetch Historical Data ---
    historical_df = fetcher.fetch_historical_data(nifty_tickers, start_date, end_date)

    if historical_df.empty:
        logging.warning("No historical data fetched. Exiting.")
        return
    print(historical_df.columns)
    print(historical_df.head())
    logging.info(f"Successfully fetched {historical_df.shape[0]} rows of historical data.")
    logging.debug(f"Sample data head:\n{historical_df.head()}")
    
    #write dataframe to csv
    historical_df.to_csv('nifty50_historical_data.csv', index=False)
    # --- 5. Initialize Snowflake Loader ---
    loader = SnowflakeLoader(snowflake_connection_params, SNOWFLAKE_TABLE_NAME)

    try:
        # --- 6. Create Snowpark Session ---
        session = loader.create_session()
        if session is None:
            logging.error("Failed to create Snowpark session. Exiting.")
            return

        # --- 7. Load Data to Snowflake ---
        loader.load_dataframe_to_snowflake(historical_df, mode="overwrite") # Options: "overwrite", "append"

    finally:
        # --- 8. Close Snowpark Session ---
        loader.close_session()

    logging.info("Nifty 50 data ingestion process completed.")

if __name__ == "__main__":
    try:
        execute()
    except Exception as e:
        logging.error(f"An error occurred during execution: {e}")
        sys.exit(1) # Exit with error code
