import apache_beam as beam
import json
import logging
from google.cloud import storage
from apache_beam.io.fileio import ReadableFile
from apache_beam.transforms.core import DoFn

class ProcessFileFn(DoFn):

    def __init__(self, input_file_pattern, archive_folder, error_folder):
        self.input_file_pattern = input_file_pattern
        self.archive_folder = archive_folder
        self.error_folder = error_folder

    def setup(self):
        # Initialize storage client once during setup
        self.storage_client = storage.Client()

    def process(self, context):
        bucket_name = 'thehotelmate_ota_pricing_data'
        bucket = self.storage_client.bucket(bucket_name)

        readable_element = context.element()
        file_name = readable_element.metadata.path.split('/')[-1]

        # Extract folder from the input file pattern
        last_index = self.input_file_pattern.rfind('/')
        second_last_index = self.input_file_pattern.rfind('/', 0, last_index)
        folder = self.input_file_pattern[second_last_index + 1:last_index + 1]
        file_path = folder + file_name

        logging.info(f"Processing file: {file_name}")

        try:
            # Read and parse the file content
            content = readable_element.read_utf8()
            json_data = json.loads(content)

            ota_name = None

            # Extract specific fields from the JSON
            required_fields = ['url', 'city', 'state', 'country', 'hotelName', 'updateBy', 'updateDate']
            for field in required_fields:
                if field not in json_data:
                    logging.warning(f"Missing field {field} in file {file_name}")

            dates_json = json_data.get('dates')

            if dates_json and isinstance(dates_json, list):
                for date_item in dates_json:
                    date_item.get('date')
                    date_item.get('day')
                    ota_json = date_item.get('otas')

                    if ota_json and isinstance(ota_json, list):
                        for ota_item in ota_json:
                            ota_name = ota_item.get('name').lower()
                            ota_item.get('price')
                            ota_item.get('rooms')

            # Successfully processed the file
            context.output(readable_element)
            logging.info(f"Successfully processed file: {file_name}")

            # Archive the file
            destination_path = f"{self.archive_folder}{file_name}"
            blob = bucket.blob(destination_path)
            blob.upload_from_string(content, content_type='application/json')
            logging.info(f"File archived to: {destination_path}")

            # Delete the original file
            source_blob = bucket.blob(file_path)
            source_blob.delete()
            logging.info(f"Original file deleted: {file_path}")

        except Exception as e:
            # Handle error and move file to error folder
            logging.error(f"Error processing file {file_name}: {e}")
            destination_path = f"{self.error_folder}{file_name}"
            error_blob = bucket.blob(destination_path)
            error_blob.upload_from_string(content, content_type='application/json')

            # Delete the original file
            source_blob = bucket.blob(file_path)
            source_blob.delete()
            logging.info(f"File moved to error folder: {destination_path}")
