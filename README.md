# System Monitoring Project (Python)

This document provides a comprehensive overview of the `system_monitoring` project, its purpose, architecture, and usage.

## Project Overview

This project is a straight up copy of https://github.com/omniti-labs/system_monitoring re-written in python.
Its core functionality is to act as a high-precision job scheduler, similar to `cron`, but with the ability to run jobs at intervals as short as one second. It is designed to execute predefined "checks" (commands or file reads), capture their output, and log it to a structured directory for later analysis.

The tool uses an `asyncio` architecture for concurrent job execution and is heavily configured to monitor PostgreSQL databases, with numerous checks defined to query internal statistics and state.

**Key Technologies:**
*   **Core:** Python
*   **Python Libraries:** `asyncio`, `psycopg`, `aiofiles`
*   **Database:** PostgreSQL

**Architecture:**
1.  **Configuration:** A central `system_monitoring.conf` file defines global settings (log directory, PID file) and a series of checks.
2.  **Scheduler:** The main script, `system_monitoring.py`, parses the config and runs the defined checks concurrently.
3.  **Check Types:**
    *   `persistent`: Long-running commands whose output is continuously logged (e.g., `iostat -kx 1`).
    *   `periodic`: Commands or file reads that are executed at a regular interval.
4.  **Logging:** Output is saved to a hierarchical directory structure: `./logs/YYYY/MM/DD/CHECK_NAME-HH.log`. The tool also manages log compression and rotation via configured cleanup jobs.
5.  **Helper Scripts:** The `util/` directory contains helper scripts that can be called by the scheduler or run independently.

## Setup and Running

### 1. Database Setup

Optional, for readability reasons but to also showcase what's possible there are checks that utilize custom database views, these views can be found in `util/dba.schema.sql` They must be created in the target database you intend to monitor. These views provide a simplified interface to PostgreSQL's internal statistics.

You can apply the schema by running the SQL file against your target database:
```bash
psql -d your_database_name -f util/dba.schema.sql
```

### 2. Dependencies

The project uses Python. Required third-party libraries are listed in `requirements.txt` and can be installed via pip:
```bash
pip install -r requirements.txt
```

### 3. Running the Monitoring Tool

The main monitoring agent can be run directly from the command line. It can be run in the foreground or as a daemon.

**To run in the foreground:**
```bash
python3 system_monitoring.py system_monitoring.conf
```

**To run as a daemon (background process):**
```bash
python3 system_monitoring.py -d system_monitoring.conf
```

### 4. Running Helper Scripts

The analysis scripts in the `util/` directory can be run independently for on-demand checks:
```bash
# Show a summary counter of postgres operations
python3 util/pg_operations.py
```

## Development Conventions

*   **Configuration:** The project uses a custom key-value configuration format. Global settings are prefixed with `GLOBAL.`, and check-specific settings are prefixed with `check.CHECK_NAME.`. Variables can be defined and substituted using the `@var_name` syntax.
*   **Logging:** All output from checks is written to timestamped log files. The format is generally plain text, prefixed with a timestamp. Headers can be dynamically generated and added to the top of new log files.
