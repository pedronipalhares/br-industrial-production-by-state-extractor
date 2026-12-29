"""
Extractor for Brazilian Industrial Production by State data from IBGE
Focus on beverage production (Fabricação de bebidas) per state
"""
import pandas as pd
import requests as rq
import numpy as np
import datetime as dt
from datetime import datetime, timedelta
import os, re, io, ssl
import logging
from pathlib import Path
from import_utils import save_dataset, ensure_datasets_dir
import sys

# Offline compatibility.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True
from requests.adapters import HTTPAdapter

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class TLSAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        context = ssl.create_default_context()
        context.check_hostname=True
        context.verify_mode = ssl.CERT_REQUIRED
        kwargs['ssl_context'] = context
        return super(TLSAdapter, self).init_poolmanager(*args, **kwargs)

class BrazilIndustrialProductionByStateExtractor:
    """Extractor for Brazilian Industrial Production by State data from IBGE"""
    
    def __init__(self):
        """Initialize the extractor"""
        # API URL for beverage production by state (table 8888)
        self.url = 'https://apisidra.ibge.gov.br/values/t/8888/n3/all/v/12606/p/all/c544/129318/d/v12606%205'
        self.filename = 'BR_INDUSTRIAL_PRODUCTION_BY_STATE_BEVERAGES.csv'
        self.session = rq.Session()
        self.session.mount('https://', TLSAdapter())

    def fetch_data(self):
        """Fetch data from the IBGE API"""
        try:
            logger.info("Fetching industrial production by state data from IBGE")
            response = self.session.get(self.url, timeout=(30, 120))
            response.raise_for_status()  # Ensure we notice bad responses
            df = pd.read_json(io.StringIO(response.text))

            # Remove the header row (first row contains column descriptions)
            df = df[1:]
            
            # Filter and rename columns based on the API response structure
            df = df.filter(['V', 'D1N', 'D3C', 'D4N'], axis=1)
            df.columns = ['Value', 'State', 'Date', 'Activity']
            
            # Process the date column
            df['Year'] = df.Date.str[:4]
            df['Month'] = df.Date.str[-2:]
            df['Date'] = pd.to_datetime(dict(year=df.Year, month=df.Month, day=1))
            df = df.drop(['Year', 'Month'], axis=1)
            
            # Convert Value to numeric, handling any non-numeric values
            df['Value'] = pd.to_numeric(df['Value'], errors='coerce')
            
            # Remove rows with missing values
            df = df.dropna()
            
            # Sort by State and Date for better organization
            df = df.sort_values(['State', 'Date'])
            
            logger.info(f"Successfully fetched {len(df)} records for {df['State'].nunique()} states")
            return df
        except Exception as e:
            logger.error(f"Error fetching data: {str(e)}")
            raise

    def save_to_csv(self, df):
        """Save the processed data to CSV"""
        try:
            output_path = save_dataset(df, self.filename, index=False)
            logger.info(f"Data saved to {output_path}")
        except Exception as e:
            logger.error(f"Error saving data: {str(e)}")
            raise

    def extract(self):
        """Extract and process the data"""
        df = self.fetch_data()
        self.save_to_csv(df)
        return df

def run():
    """Run the extractor"""
    with track_run("br_industrial_production_by_state") as stats:
        extractor = BrazilIndustrialProductionByStateExtractor()
        df = extractor.extract()

        df_db = (
            df.assign(
                date=pd.to_datetime(df["Date"]).dt.date,
                value=pd.to_numeric(df["Value"], errors="coerce"),
                dims=df.apply(
                    lambda r: {"state": r["State"], "activity": r["Activity"]},
                    axis=1,
                ),
            )
            .dropna(subset=["value"])
            [["date", "value", "dims"]]
        )
        result = record_series(df_db,
            series_id="BR_INDUSTRIAL_PRODUCTION_BY_STATE_BEVERAGES",
            run_id=stats["run_id"])
        stats["rows_written"] += result.rows_written
        stats["rows_added"]   += result.rows_added
        stats["rows_revised"] += result.rows_revised
        return df

if __name__ == "__main__":
    run()