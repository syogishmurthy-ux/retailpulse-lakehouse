"""One place for every name the project uses, so each environment only changes the catalog."""

from dataclasses import dataclass


@dataclass(frozen=True)
class ProjectConfig:
    catalog: str

    # Schemas follow the medallion layers
    @property
    def landing_schema(self) -> str:
        return f"{self.catalog}.landing"

    @property
    def bronze_schema(self) -> str:
        return f"{self.catalog}.bronze"

    @property
    def silver_schema(self) -> str:
        return f"{self.catalog}.silver"

    @property
    def gold_schema(self) -> str:
        return f"{self.catalog}.gold"

    @property
    def ops_schema(self) -> str:
        return f"{self.catalog}.ops"

    # Raw files land in a Unity Catalog volume (serverless cannot use DBFS root)
    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/landing/raw"

    @property
    def checkpoint_path(self) -> str:
        return f"/Volumes/{self.catalog}/landing/checkpoints"

    def landing_folder(self, entity: str) -> str:
        return f"{self.landing_path}/{entity}"

    def checkpoint_folder(self, table_name: str) -> str:
        return f"{self.checkpoint_path}/{table_name}"


ENTITIES = ["stores", "suppliers", "product_changes", "sales_events", "shipment_updates"]


def config_for(environment: str) -> ProjectConfig:
    environment_to_catalog = {
        "dev": "retailpulse_dev",
        "sit": "retailpulse_sit",
        "preprod": "retailpulse_preprod",
        "prod": "retailpulse_prod",
    }
    if environment not in environment_to_catalog:
        raise ValueError(f"Unknown environment: {environment}")
    return ProjectConfig(catalog=environment_to_catalog[environment])
