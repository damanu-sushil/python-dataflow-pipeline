import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io.gcp.bigquery import ReadFromBigQuery, WriteToBigQuery, BigQueryDisposition
from apache_beam.io.fileio import MatchFiles, ReadMatches
from google.cloud import bigquery

# Assuming you have these classes defined similarly to your Java implementation
from process_file_fn import ProcessFileFn
from transform import Transform
from extract_key_fn import ExtractKeyFn
from gcpInfo import GcpInfo
from compare_and_merge_fn import CompareAndMergeFn
from schema_generator import SchemaGenerator  # Adjust this import as necessary


class StarterPipelineMain:
    def run(self, args):
        options = PipelineOptions(args)
        project_id = GcpInfo.PROJECT_ID
        dataset = GcpInfo.DATASET

        pipeline = beam.Pipeline(options=options)

        otas = GcpInfo.get_otas()

        hotel_property_temp = GcpInfo.TEMP_PATH
        input_file_pattern = GcpInfo.ALL_FILEPATH

        # Match and read files
        pcollection = (pipeline
                       | 'MatchAllFiles' >> MatchFiles(file_pattern=input_file_pattern)
                       | 'ReadMatchedFiles' >> ReadMatches())

        archive_folder = GcpInfo.ARCHIVE_FOLDER_PATH
        error_folder = GcpInfo.ERROR_FOLDER_PATH

        # Process files
        filter_file = (pcollection
                       | 'ProcessFiles' >> beam.ParDo(ProcessFileFn(input_file_pattern, archive_folder, error_folder)))

        if otas:
            for table_name in otas:
                # Get table schema
                table_schema = SchemaGenerator.get_schema()  # Call the method, not the class

                fully_reference_path = f"{GcpInfo.DATASET_PATH}{table_name}"

                client = bigquery.Client(project=project_id)
                table_ref = f"{project_id}.{dataset}.{table_name}"

                try:
                    table = client.get_table(table_ref)  # Fetch table metadata if it exists
                except bigquery.NotFound:
                    table = None

                # Apply the transformation for each table name
                transform_data = (filter_file
                                  | f'Transform-{table_name}' >> beam.ParDo(Transform(table_name)))

                if table is not None:
                    # Read from BigQuery and extract keys
                    bq_rows = (pipeline
                               | f'ReadBQRows-{table_name}' >> ReadFromBigQuery(table=fully_reference_path)
                               | f'ExtractBQKeys-{table_name}' >> beam.ParDo(ExtractKeyFn()))

                    transform_data_key = (transform_data
                                          | f'ExtractTransformKeys-{table_name}' >> beam.ParDo(ExtractKeyFn()))

                    # Merge data and write it
                    merge_data = ({'transformData': transform_data_key, 'bqRows': bq_rows}
                                  | f'CoGroupByKey-{table_name}' >> beam.CoGroupByKey()
                                  | f'CompareAndMerge-{table_name}' >> beam.ParDo(CompareAndMergeFn('transformData', 'bqRows')))

                    (merge_data
                     | f'WriteMergedData-{table_name}' >> WriteToBigQuery(
                         table=fully_reference_path,
                         schema=table_schema,
                         create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                         write_disposition=BigQueryDisposition.WRITE_TRUNCATE,
                         custom_gcs_temp_location=hotel_property_temp))

                else:
                    # Write transformed data directly to BigQuery if no existing table
                    (transform_data
                     | f'WriteTransformData-{table_name}' >> WriteToBigQuery(
                         table=fully_reference_path,
                         schema=table_schema,
                         create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                         write_disposition=BigQueryDisposition.WRITE_APPEND,
                         custom_gcs_temp_location=hotel_property_temp))

        pipeline.run()


if __name__ == '__main__':
    import sys
    StarterPipelineMain().run(sys.argv)
