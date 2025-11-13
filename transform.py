import json
import apache_beam as beam
from apache_beam.io import fileio

class Transform(beam.DoFn):
    def __init__(self, table_name):
        self.table_name = table_name

    def process(self, element):
        readable_file = element

        try:
            content = readable_file.read().decode('utf-8')
            json_node = json.loads(content)

            property_id = json_node.get("propertyId")
            url = json_node.get("url")
            city = json_node.get("city", None)
            state = json_node.get("state", None)
            country = json_node.get("country", None)
            property_name = json_node.get("propertyName")
            update_date = json_node.get("updateDate")
            updated_by = json_node.get("updateBy")

            dates = json_node.get("dates", [])
            for specific_json_node in dates:
                date = specific_json_node.get("date")
                day = specific_json_node.get("day")
                otas = specific_json_node.get("otas", [])

                for specific_ota_json in otas:
                    name = specific_ota_json.get("name").lower()

                    if name == self.table_name:
                        row = {
                            "name": name,
                            "propertyName": property_name,
                            "propertyId": property_id,
                            "url": url,
                            "city": city,
                            "state": state,
                            "country": country,
                            "date": date,
                            "day": day,
                            "price": specific_ota_json.get("price", 0.0),
                            "updateDate": update_date,
                            "updateBy": updated_by,
                            "rooms": specific_ota_json.get("rooms") if isinstance(specific_ota_json.get("rooms"), str) else None,
                            "currency": specific_ota_json.get("currency"),
                        }
                        yield row

        except Exception as e:
            print(f"Error processing element: {e}")
