#!/usr/bin/env python3

import argparse
import asyncio
import base64
import bz2
import configparser
import gzip
import logging
import os
import re
import select
import shlex
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import aiofiles
import psycopg

# Basic logging configuration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Monitoring:
    def __init__(self, config_file, daemonize=False, show_check=None, show_time=None):
        self.config_file = config_file
        self.daemonize = daemonize
        self.show_check = show_check
        self.show_time = show_time
        self.config = {}
        self.checks = {}
        self.job_id_counter = 1
        self.log_handles = {}
        self.previous_log_suffix = None
        self.log_handle_lock = asyncio.Lock()

    def run(self):
        """Main entry point for the monitoring script."""
        self.read_config()
        self.validate_config()

        if self.show_check:
            self.show_data()
            return

        if self.daemonize:
            self.daemonize_process()

        self.handle_pidfile()

        try:
            asyncio.run(self.main_loop())
        except KeyboardInterrupt:
            logging.info("Shutting down monitoring.")
        finally:
            self.cleanup()

    def read_config(self):
        """Reads and parses the configuration file."""
        logging.info(f"Reading configuration from {self.config_file}")
        self.config = {'GLOBAL': {'env': {}, 'var': {}}, 'CHECKS': {}}
        
        config_patterns = [
            (re.compile(r'GLOBAL\.var\.([A-Za-z0-9_]+)\s*=\s*(.*)'), 
             lambda m: self.config['GLOBAL']['var'].update({m.group(1): m.group(2)})),
            (re.compile(r'GLOBAL\.env\.([^\s=]+)\s*=\s*(.*)'),
             lambda m: self.config['GLOBAL']['env'].update({m.group(1): m.group(2)})),
            (re.compile(r'GLOBAL\.(logdir|pidfile)\s*=\s*(.*)'),
             lambda m: self.config['GLOBAL'].update({m.group(1): m.group(2)})),
            (re.compile(r'check\.([A-Za-z0-9_]+)\.env\.([^\s=]+)\s*=\s*(.*)'),
             lambda m: self.config['CHECKS'].setdefault(m.group(1), {'env': {}})['env'].update({m.group(2): m.group(3)})),
            (re.compile(r'check\.([A-Za-z0-9_]+)\.(type|exec|interval|minwait|header|logduration|ignore)\s*=\s*(.*)'),
             lambda m: self.config['CHECKS'].setdefault(m.group(1), {'env': {}}).update({m.group(2): m.group(3)}))
        ]

        with open(self.config_file, 'r') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                
                for pattern, handler in config_patterns:
                    if match := pattern.match(line):
                        handler(match)
                        break
                else:
                    logging.warning(f"Unknown configuration line: {line}")

        # Substitute variables
        self._substitute_config_vars()


    def _substitute_config_vars(self):
        """Substitute @var references in exec and header commands."""
        if 'var' not in self.config['GLOBAL']:
            return

        var_map = self.config['GLOBAL']['var']
        # Sort keys by length, descending, to match longest first
        sorted_vars = sorted(var_map.keys(), key=len, reverse=True)
        
        for check_name, check_config in self.config['CHECKS'].items():
            for field in ['exec', 'header']:
                if field in check_config:
                    for var_name in sorted_vars:
                        check_config[field] = check_config[field].replace(f'@{var_name}', var_map[var_name])


    def validate_config(self):
        """Validates the parsed configuration."""
        logging.info("Validating configuration.")
        if 'logdir' not in self.config['GLOBAL']:
            raise ValueError("GLOBAL.logdir is not defined in the configuration.")
        
        logdir = Path(self.config['GLOBAL']['logdir'])
        if not logdir.exists():
            logging.info(f"Log directory {logdir} does not exist. Creating it.")
            logdir.mkdir(parents=True, exist_ok=True)

        for name, config in self.config['CHECKS'].items():
            config['name'] = name
            if 'type' not in config or config['type'] not in ['persistent', 'periodic']:
                raise ValueError(f"Invalid or missing type for check '{name}'.")
            if config['type'] == 'periodic' and 'interval' not in config:
                raise ValueError(f"Missing interval for periodic check '{name}'.")
            
            # Add 2>&1 to exec if not reading from a file and not already redirected
            if 'exec' in config and not config['exec'].lstrip().startswith('<') and '2>' not in config['exec']:
                config['exec'] += ' 2>&1'

            # Process header command
            if 'header' in config and config['header'].startswith('!'):
                cmd = config['header'][1:].strip()
                logging.info(f"Executing header command for {name}: {cmd}")
                env = self._get_check_env(config)
                result = subprocess.run(cmd, shell=True, capture_output=True, text=True, env=env)
                config['header'] = result.stdout.strip() + '\n'

            self.checks[name] = config
        logging.info("Configuration is valid.")

    def _get_check_env(self, check_config):
        """Get environment variables for a check, merging global and check-specific."""
        env = os.environ.copy()
        env.update(self.config['GLOBAL'].get('env', {}))
        env.update(check_config.get('env', {}))
        return env

    def daemonize_process(self):
        """Daemonizes the current process."""
        logging.info("Daemonizing process.")
        try:
            pid = os.fork()
            if pid > 0:
                # Exit first parent
                sys.exit(0)
        except OSError as e:
            logging.error(f"fork #1 failed: {e}")
            sys.exit(1)

        os.setsid()
        os.umask(0)

        try:
            pid = os.fork()
            if pid > 0:
                # Exit second parent
                sys.exit(0)
        except OSError as e:
            logging.error(f"fork #2 failed: {e}")
            sys.exit(1)

        # Redirect standard file descriptors
        sys.stdout.flush()
        sys.stderr.flush()
        si = open(os.devnull, 'r')
        so = open(os.devnull, 'a+')
        se = open(os.devnull, 'a+')
        os.dup2(si.fileno(), sys.stdin.fileno())
        os.dup2(so.fileno(), sys.stdout.fileno())
        os.dup2(se.fileno(), sys.stderr.fileno())
        logging.info("Process daemonized.")

    def handle_pidfile(self):
        """Manages the PID file."""
        pidfile_path_str = self.config['GLOBAL'].get('pidfile')
        if not pidfile_path_str:
            return
        
        pidfile_path = Path(pidfile_path_str)

        if pidfile_path.exists():
            try:
                with pidfile_path.open('r') as f:
                    old_pid = int(f.read().strip())
                # Check if the process is running
                os.kill(old_pid, 0)
                logging.error(f"PID file {pidfile_path} exists and process {old_pid} is running. Aborting.")
                sys.exit(1)
            except (IOError, ValueError, ProcessLookupError):
                # PID file is stale
                logging.warning(f"Stale PID file found: {pidfile_path}. Overwriting.")
        
        try:
            with pidfile_path.open('w') as f:
                f.write(str(os.getpid()))
            logging.info(f"Wrote current PID {os.getpid()} to {pidfile_path}")
        except IOError as e:
            logging.error(f"Unable to write to PID file {pidfile_path}: {e}")
            sys.exit(1)

    def cleanup(self):
        """Cleans up resources on exit."""
        pidfile_path_str = self.config['GLOBAL'].get('pidfile')
        if pidfile_path_str:
            pidfile_path = Path(pidfile_path_str)
            if pidfile_path.exists():
                try:
                    pidfile_path.unlink()
                    logging.info(f"Removed PID file {pidfile_path}.")
                except IOError as e:
                    logging.error(f"Error removing PID file {pidfile_path}: {e}")
        
        # This part will be handled by async_cleanup
        for handle in self.log_handles.values():
            if hasattr(handle, 'close') and not handle.closed:
                handle.close()
        logging.info("Closed all log files.")

    async def async_cleanup(self):
        """Asynchronous cleanup of resources."""
        pidfile_path_str = self.config['GLOBAL'].get('pidfile')
        if pidfile_path_str:
            pidfile_path = Path(pidfile_path_str)
            if pidfile_path.exists():
                try:
                    pidfile_path.unlink()
                    logging.info(f"Removed PID file {pidfile_path}.")
                except IOError as e:
                    logging.error(f"Error removing PID file {pidfile_path}: {e}")

        async with self.log_handle_lock:
            for handle, _ in self.log_handles.values():
                await handle.close()
            self.log_handles.clear()
        logging.info("Closed all async log files.")

    async def main_loop(self):
        """The main asyncio event loop."""
        logging.info("Starting main monitoring loop.")
        tasks = []
        for name, check_config in self.checks.items():
            if check_config['type'] == 'persistent':
                tasks.append(asyncio.create_task(self.run_persistent_check(check_config)))
            elif check_config['type'] == 'periodic':
                tasks.append(asyncio.create_task(self.run_periodic_check(check_config)))
        
        try:
            await asyncio.gather(*tasks)
        finally:
            await self.async_cleanup()

    async def _get_log_handle(self, check_name):
        """Gets the current log file handle for a check, handling rotation."""
        now = datetime.now()
        log_suffix = now.strftime('-%Y-%m-%d-%H.log')

        async with self.log_handle_lock:
            if check_name in self.log_handles:
                handle, old_suffix = self.log_handles[check_name]
                if old_suffix == log_suffix:
                    return handle
                await handle.close()

            log_dir = Path(self.config['GLOBAL']['logdir']) / now.strftime('%Y/%m/%d')
            log_dir.mkdir(parents=True, exist_ok=True)
            log_file = log_dir / f"{check_name}{log_suffix}"
            
            is_new_file = not log_file.exists() or log_file.stat().st_size == 0

            handle = await aiofiles.open(log_file, 'a')
            self.log_handles[check_name] = (handle, log_suffix)

            check_config = self.checks[check_name]
            if is_new_file and 'header' in check_config:
                header_line = self._format_log_line(check_config['header'], ':h')
                await handle.write(header_line)
                await handle.flush()

            return handle

    def _format_log_line(self, line, job_id):
        """Formats a single line for logging."""
        ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S %Z')
        return f"{ts}\t{line}"

    def _get_job_id(self):
        """Generates a unique, encoded job ID."""
        job_id = self.job_id_counter
        self.job_id_counter += 1
        encoded = base64.b64encode(job_id.to_bytes(4, 'big')).decode('ascii')
        # Replicate Perl script's stripping of padding
        return encoded.replace('=', '').lstrip('A')

    async def run_persistent_check(self, check_config):
        """Runs a persistent check as a long-running subprocess."""
        name = check_config['name']
        cmd = check_config['exec']
        ignore = check_config.get('ignore', '0') != '0'
        env = self._get_check_env(check_config)
        
        logging.info(f"Starting persistent check '{name}': {cmd}")
        
        process = await asyncio.create_subprocess_shell(
            cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env=env
        )

        job_id = self._get_job_id()

        while True:
            try:
                line_bytes = await process.stdout.readline()
                if not line_bytes:
                    break
                
                if not ignore:
                    line = line_bytes.decode('utf-8', errors='replace')
                    log_line = self._format_log_line(line, job_id)
                    handle = await self._get_log_handle(name)
                    await handle.write(log_line)
                    await handle.flush()
            except Exception as e:
                logging.error(f"Error in persistent check '{name}': {e}")
                break

        await process.wait()
        logging.warning(f"Persistent check '{name}' exited with code {process.returncode}.")

    async def run_periodic_check(self, check_config):
        """Runs a periodic check at a specified interval."""
        name = check_config['name']
        cmd = check_config['exec']
        interval = int(check_config['interval'])
        ignore = check_config.get('ignore', '0') != '0'
        env = self._get_check_env(check_config)
        is_file_read = cmd.lstrip().startswith('<')
        
        if is_file_read:
            filepath = cmd.lstrip()[1:].strip()
            logging.info(f"Starting periodic file check '{name}' every {interval}s: {filepath}")
        else:
            logging.info(f"Starting periodic command check '{name}' every {interval}s: {cmd}")

        while True:
            job_id = self._get_job_id()
            output = ""
            try:
                if is_file_read:
                    async with aiofiles.open(filepath, 'r') as f:
                        output = await f.read()
                elif '@psql' in cmd:
                    output = await self.run_psql_check(check_config, cmd)
                else:
                    process = await asyncio.create_subprocess_shell(
                        cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.STDOUT,
                        env=env
                    )
                    stdout, _ = await process.communicate()
                    output = stdout.decode('utf-8', errors='replace')

                if not ignore and output:
                    handle = await self._get_log_handle(name)
                    for line in output.splitlines(True):
                        log_line = self._format_log_line(line, job_id)
                        await handle.write(log_line)
                    await handle.flush()

            except Exception as e:
                logging.error(f"Error executing check '{name}': {e}")

            await asyncio.sleep(interval)

    async def run_psql_check(self, check_config, cmd):
        """Executes a PostgreSQL check using the psycopg library."""
        # This is a simplified example. A real implementation would need more robust parsing.
        query_match = re.search(r"COPY \((.*)\) TO STDOUT", cmd, re.IGNORECASE)
        if not query_match:
            logging.warning(f"Could not parse psql query for check '{check_config['name']}'. Falling back to shell.")
            process = await asyncio.create_subprocess_shell(
                cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env=self._get_check_env(check_config)
            )
            stdout, _ = await process.communicate()
            return stdout.decode('utf-8', errors='replace')

        query = query_match.group(1)
        
        env = self._get_check_env(check_config)
        conn_info_parts = []
        if env.get('PGHOST'): conn_info_parts.append(f"host={env['PGHOST']}")
        if env.get('PGPORT'): conn_info_parts.append(f"port={env['PGPORT']}")
        if env.get('PGDATABASE'): conn_info_parts.append(f"dbname={env['PGDATABASE']}")
        if env.get('PGUSER'): conn_info_parts.append(f"user={env['PGUSER']}")
        if env.get('PGPASSWORD'): conn_info_parts.append(f"password={shlex.quote(env['PGPASSWORD'])}")
        conn_info = " ".join(conn_info_parts)
        
        try:
            async with await psycopg.AsyncConnection.connect(conn_info, autocommit=True) as aconn:
                async with aconn.cursor() as acur:
                    await acur.execute(query)
                    
                    # Mimic the COPY TO STDOUT tab-separated format
                    output_lines = []
                    async for record in acur:
                        output_lines.append("\t".join(map(str, record)) + "\n")
                    return "".join(output_lines)
        except Exception as e:
            logging.error(f"PostgreSQL check '{check_config['name']}' failed: {e}")
            return ""

    def show_data(self):
        """Finds and prints log data for a specific check and time."""
        # This is a placeholder for the `show_data` functionality.
        # A full implementation would be more complex.
        logging.info(f"Showing data for check '{self.show_check}' at '{self.show_time}'")
        
        try:
            search_time = datetime.strptime(self.show_time, '%Y-%m-%d %H:%M:%S')
        except ValueError:
            logging.error("Invalid time format. Please use 'YYYY-MM-DD HH:MI:SS'.")
            return

        logdir = Path(self.config['GLOBAL']['logdir'])
        check_name = self.show_check
        
        # Search for the log file, starting from the specified hour
        current_time = search_time
        while current_time < datetime.now():
            log_path_dir = logdir / current_time.strftime('%Y/%m/%d')
            log_file_name = f"{check_name}-{current_time.strftime('%Y-%m-%d-%H')}.log"
            log_file = log_path_dir / log_file_name
            
            found_file = None
            for ext in ['', '.gz', '.bz2']:
                if (log_file.with_suffix(log_file.suffix + ext)).exists():
                    found_file = log_file.with_suffix(log_file.suffix + ext)
                    break
            
            if found_file:
                logging.info(f"Found log file: {found_file}")
                self._print_log_data(found_file, search_time)
                return # Stop after finding and printing the first relevant block
            
            # Move to the next hour
            current_time = datetime.fromtimestamp(current_time.timestamp() + 3600)

        logging.warning("No log data found for the specified check and time.")

    def _print_log_data(self, file_path, search_time):
        """Reads a log file (plain or compressed) and prints the relevant data block."""
        opener = open
        if file_path.suffix == '.gz':
            opener = gzip.open
        elif file_path.suffix == '.bz2':
            opener = bz2.open

        first_block_found = False
        data_marker = None

        with opener(file_path, 'rt', errors='replace') as f:
            for line in f:
                match = re.match(r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})', line)
                if not match:
                    continue
                
                line_time_str = match.group(1)
                line_time = datetime.strptime(line_time_str, '%Y-%m-%d %H:%M:%S')

                if line_time >= search_time:
                    parts = line.split('\t')
                    if len(parts) < 3: continue
                    
                    current_marker = parts[1] # The job_id or timestamp for persistent

                    if not first_block_found:
                        print(line, end='')
                        first_block_found = True
                        data_marker = current_marker
                    elif data_marker == current_marker:
                        print(line, end='')
                    else:
                        # End of the relevant data block
                        return


def main():
    parser = argparse.ArgumentParser(description="A Python implementation of system_monitoring.pl.")
    parser.add_argument('config_file', help="Path to the configuration file.")
    parser.add_argument('-d', '--daemonize', action='store_true', help="Daemonize the process.")
    parser.add_argument('-s', '--show', dest='show_check', help="Show data for a specific check.")
    parser.add_argument('-t', '--time', dest='show_time', help="Time for showing data (YYYY-MM-DD HH:MI:SS).")

    args = parser.parse_args()

    if (args.show_check and not args.show_time) or (args.show_time and not args.show_check):
        parser.error("-s/--show and -t/--time must be used together.")

    monitor = Monitoring(
        config_file=args.config_file,
        daemonize=args.daemonize,
        show_check=args.show_check,
        show_time=args.show_time
    )
    monitor.run()

if __name__ == "__main__":
    main()
