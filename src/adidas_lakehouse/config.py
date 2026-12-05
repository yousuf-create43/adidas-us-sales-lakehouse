import os
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    catalog: str = os.getenv("ADIDAS_CATALOG", "main")
    schema: str = os.getenv("ADIDAS_SCHEMA", "adidas_sales")
    volume: str = os.getenv("ADIDAS_VOLUME", "adidas_files")

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}/landing"

    @property
    def bronze_table(self) -> str:
        return f"{self.catalog}.{self.schema}.bronze_sales_raw"

    @property
    def silver_table(self) -> str:
        return f"{self.catalog}.{self.schema}.silver_sales"

    @property
    def quarantine_table(self) -> str:
        return f"{self.catalog}.{self.schema}.silver_sales_quarantine"

    @property
    def gold_daily_table(self) -> str:
        return f"{self.catalog}.{self.schema}.gold_sales_daily"

    @property
    def gold_monthly_table(self) -> str:
        return f"{self.catalog}.{self.schema}.gold_sales_monthly"

    @property
    def warehouse_prefix(self) -> str:
        return f"{self.catalog}.{self.schema}"

settings = Settings()
