import apache_beam as beam
import logging

class CompareAndMergeFn(beam.DoFn):
    def __init__(self, transform_data_tag, bq_rows_tag):
        super().__init__()
        self.transform_data_tag = transform_data_tag
        self.bq_rows_tag = bq_rows_tag

    def process(self, element):
        key, cogbk_result = element
        transform_data_rows = cogbk_result.get(self.transform_data_tag, [])
        bq_rows = cogbk_result.get(self.bq_rows_tag, [])

        merged_row = {}

        logging.info(f"Merging data for key: {key}")

        # Merging logic
        for row in bq_rows:
            match = False
            for transform_row in transform_data_rows:
                if self.is_equal_row(row, transform_row):
                    merged_row.update(transform_row)  # Update with transform row data
                    match = True
                    logging.info(f"Match found for BQ row and transform row on key: {key}")
                    break

            if not match:
                merged_row.update(row)  # If no match, add bq row data

        for transform_row in transform_data_rows:
            match = False
            for row in bq_rows:
                if self.is_equal_row(transform_row, row):
                    match = True
                    break
            if not match:
                merged_row.update(transform_row)  # Add unmatched transform row data

        logging.info(f"Completed merging for key: {key}")
        yield merged_row

    def is_equal_row(self, row, other_row):
        return (row.get("propertyId") == other_row.get("propertyId") and
                row.get("propertyName") == other_row.get("propertyName") and
                row.get("name") == other_row.get("name") and
                row.get("date") == other_row.get("date") and
                row.get("url") == other_row.get("url") and
                row.get("day") == other_row.get("day"))
