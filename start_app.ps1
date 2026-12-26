Write-Host "Starting PWHL Analytics Rust App..." -ForegroundColor Green
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RepoRoot
$env:PATH += ";$env:USERPROFILE\.cargo\bin"
if (-not $env:PORT) { $env:PORT = "8501" }
Write-Host "App will be available at: http://localhost:$($env:PORT)" -ForegroundColor Yellow
cargo run --release --manifest-path "$RepoRoot\rust_app\Cargo.toml"
