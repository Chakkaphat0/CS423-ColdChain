# CS423-ColdChain

Cold Chain Monitoring System for CS423.

## Overview
This project is an IoT-based Cold Chain Monitoring system. It tracks and monitors temperature data to ensure the integrity of the cold chain process.

## Project Structure
- `src/` & `include/` & `lib/`: C++ source files (PlatformIO / ESP32 project).
- `main.py`: Python script, likely for data processing or interfacing.
- `dashboard.html`: Web interface for monitoring data.
- `install_influxdb3.sh` & `influxdb3.zip`: Scripts and resources for setting up InfluxDB for time-series data storage.
- `wokwi.toml` & `diagram.json`: Wokwi simulation configuration files.

## Setup Instructions
1. **Hardware/Simulation**: Use PlatformIO to build and upload the C++ code, or use Wokwi to simulate the circuit (`diagram.json`).
2. **Database**: Run `install_influxdb3.sh` to set up InfluxDB.
3. **Dashboard**: Open `dashboard.html` to view the monitoring interface.

