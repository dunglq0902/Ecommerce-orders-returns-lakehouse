# ShopLake V2 dashboard

Streamlit reads the published checkpoint from PostgreSQL, verifies the manifest and both CSV checksums, and displays sales and refund metrics.

Set `SCHEMA_PREFIX`, `SHOPLAKE_V2_DATASET_ID`, and `SHOPLAKE_V2_READ_DSN` in your environment or explicit application environment file. The database role needs read access to `shoplake_v2.latest_publications`.

```powershell
python -m pip install -e . -r dashboard/requirements.txt
$env:SHOPLAKE_ENV_FILE = ".env"
python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```
