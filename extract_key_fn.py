import apache_beam as beam

class ExtractKeyFn(beam.DoFn):
    def __init__(self):
        super().__init__()

    def process(self, element):
        # Assuming `element` is a dictionary representing a TableRow
        row = element
        
        # Constructing the key using formatted string
        key = f"{row.get('name')}_{row.get('propertyId')}_{row.get('propertyName')}_{row.get('url')}_{row.get('date')}_{row.get('day')}"
        
        # Yielding a key-value pair as a tuple
        yield (key, row)

# Example usage within a pipeline
# with beam.Pipeline() as pipeline:
#     input_data = ...  # your input data source here
#     output = (
#         pipeline
#         | 'ReadInput' >> beam.Create(input_data)
#         | 'ExtractKeys' >> beam.ParDo(ExtractKeyFn())
#         | 'PrintOutput' >> beam.Map(print)  # for demonstration
#     )
