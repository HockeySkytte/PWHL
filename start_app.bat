@echo off
echo Starting PWHL Analytics Rust App...
cd /d "%~dp0"
if "%PORT%"=="" set PORT=8501
echo App will be available at: http://localhost:%PORT%
cargo run --release --manifest-path "%~dp0rust_app\Cargo.toml"
pause
