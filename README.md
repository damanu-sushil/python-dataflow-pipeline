# GCS to BigQuery ETL Pipeline

![Python](https://img.shields.io/badge/Python-3.8%2B-blue?style=flat-square&logo=python)
![Apache Beam](https://img.shields.io/badge/Apache%20Beam-2.50%2B-orange?style=flat-square&logo=apache)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-Dataflow-4285F4?style=flat-square&logo=google-cloud)
![GCS](https://img.shields.io/badge/GCS-Storage-4285F4?style=flat-square&logo=google-cloud)
![BigQuery](https://img.shields.io/badge/BigQuery-Analytics-669DF6?style=flat-square&logo=google-bigquery)

A production-ready ETL pipeline that extracts JSON data from Google Cloud Storage, transforms it using Python, and loads it into multiple BigQuery tables using Apache Beam and Google Cloud Dataflow with batch processing.

## Architecture

```
GCS Bucket (JSON files) → Apache Beam Pipeline → Dataflow → BigQuery Tables (Batch Write)
```

## Prerequisites

- Python 3.8 or higher
- Google Cloud Platform account with billing enabled
- GCP Project with the following APIs enabled:
  - Cloud Dataflow API
  - Cloud Storage API
  - BigQuery API
- Service account with appropriate permissions:
  - `roles/dataflow.worker`
  - `roles/storage.objectViewer`
  - `roles/bigquery.dataEditor`

## Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/your-username/gcs-bigquery-etl-pipeline.git
   cd gcs-bigquery-etl-pipeline
   ```

2. **Create a virtual environment**
   ```bash
   uv init
   uv add <package-name> 
   uv sync -- all-packages
   ```

3. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

4. **Set up Google Cloud credentials**
   ```bash
   export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your/service-account-key.json"
   ```

## Dependencies

Create a `requirements.txt` file with:

```
apache-beam[gcp]==2.50.0
google-cloud-storage==2.10.0
google-cloud-bigquery==3.11.0
```

## Monitoring

Monitor your Dataflow jobs:

1. **GCP Console**: Navigate to Dataflow → Jobs
2. **Command Line**:
   ```bash
   gcloud dataflow jobs list --region=us-central1
   gcloud dataflow jobs describe JOB_ID --region=us-central1
   ```

## Testing

Run unit tests:

```bash
python -m pytest tests/
```

## Troubleshooting

### Common Issues

1. **Permission Denied**: Ensure your service account has the necessary IAM roles
2. **Memory Errors**: Increase `--machine_type` or `--max_num_workers`
3. **Slow Performance**: Adjust `--num_workers` and `batch_size` parameters
4. **Schema Mismatch**: Verify BigQuery table schemas match your data structure

## Performance Optimization

- Adjust `batch_size` based on record size (default: 1000)
- Use appropriate machine types for your data volume
- Enable autoscaling with `--autoscaling_algorithm=THROUGHPUT_BASED`
- Consider partitioning large BigQuery tables

## Security Best Practices

- Never commit service account keys to version control
- Use Secret Manager for sensitive configuration
- Implement least privilege IAM policies
- Enable VPC Service Controls for data isolation

## License

MIT License - see LICENSE file for details

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## Support

For issues and questions:
- Open an issue in the GitHub repository
- Check the [Apache Beam documentation](https://beam.apache.org/documentation/)
- Review [Google Cloud Dataflow documentation](https://cloud.google.com/dataflow/docs)

---

**Built with ❤️ using Apache Beam and Google Cloud Platform**