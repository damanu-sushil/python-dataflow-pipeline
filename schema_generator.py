from google.cloud import bigquery

class SchemaGenerator:
    @staticmethod
    def get_schema():
        field_schemas = [
            {"name": "name", "type": "STRING", "mode": "NULLABLE"},
            {"name": "propertyName", "type": "STRING", "mode": "NULLABLE"},
            {"name": "propertyId", "type": "INTEGER", "mode": "NULLABLE"},
            {"name": "url", "type": "STRING", "mode": "NULLABLE"},
            {"name": "city", "type": "STRING", "mode": "NULLABLE"},
            {"name": "state", "type": "STRING", "mode": "NULLABLE"},
            {"name": "country", "type": "STRING", "mode": "NULLABLE"},
            {"name": "date", "type": "DATE", "mode": "NULLABLE"},
            {"name": "day", "type": "STRING", "mode": "NULLABLE"},
            {"name": "price", "type": "FLOAT", "mode": "NULLABLE"},
            {"name": "currency", "type": "STRING", "mode": "NULLABLE"},
            {"name": "rooms", "type": "STRING", "mode": "NULLABLE"},
            {"name": "updateDate", "type": "DATETIME", "mode": "NULLABLE"},
            {"name": "updateBy", "type": "STRING", "mode": "NULLABLE"},
            {"name": "optimizeDate", "type": "DATETIME", "mode": "NULLABLE"},
            {"name": "optimizeBy", "type": "STRING", "mode": "NULLABLE"},
        ]

        return {"fields": field_schemas}

# Usage Example:
# schema = SchemaGenerator.get_schema()
# print(schema)
