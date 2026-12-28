# Upload the Olist Kaggle CSVs into Unity Catalog volume folders.
# Prerequisites:
#   winget install Databricks.DatabricksCLI
#   databricks auth login --host https://dbc-20f3d6d8-64a6.cloud.databricks.com
# Bronze must already have created /Volumes/olist/landing/raw/<entity>/.

[CmdletBinding()]
param(
    [string]$SourceDir = "C:\Users\xavie\Downloads\Olist Brazilian E-Commerce\archive",
    [string]$Catalog = "olist",
    [string]$Profile = "olist"
)

$ErrorActionPreference = "Stop"

$uploads = @(
    @{ Entity = "orders"; File = "olist_orders_dataset.csv" },
    @{ Entity = "order_items"; File = "olist_order_items_dataset.csv" },
    @{ Entity = "order_payments"; File = "olist_order_payments_dataset.csv" },
    @{ Entity = "order_reviews"; File = "olist_order_reviews_dataset.csv" },
    @{ Entity = "customers"; File = "olist_customers_dataset.csv" },
    @{ Entity = "sellers"; File = "olist_sellers_dataset.csv" },
    @{ Entity = "products"; File = "olist_products_dataset.csv" },
    @{ Entity = "geolocation"; File = "olist_geolocation_dataset.csv" },
    @{ Entity = "category_translation"; File = "product_category_name_translation.csv" }
)

if (-not (Get-Command databricks -ErrorAction SilentlyContinue)) {
    throw "Databricks CLI is not on PATH. Install it with: winget install Databricks.DatabricksCLI"
}

foreach ($upload in $uploads) {
    $local = Join-Path $SourceDir $upload.File
    if (-not (Test-Path $local)) {
        throw "Missing source file: $local"
    }

    $remoteDir = "dbfs:/Volumes/$Catalog/landing/raw/$($upload.Entity)"
    $remote = "$remoteDir/$($upload.File)"

    Write-Host "Uploading $($upload.File) -> $remote"
    databricks fs cp $local $remote --overwrite --profile $Profile
    if ($LASTEXITCODE -ne 0) {
        throw "Upload failed for $($upload.Entity)"
    }
}

Write-Host ""
Write-Host "Verifying remote folders..."
foreach ($upload in $uploads) {
    $remoteDir = "dbfs:/Volumes/$Catalog/landing/raw/$($upload.Entity)"
    Write-Host "===== $($upload.Entity) ====="
    databricks fs ls $remoteDir --profile $Profile
    if ($LASTEXITCODE -ne 0) {
        throw "Verification failed for $($upload.Entity)"
    }
}

Write-Host "Upload complete."
