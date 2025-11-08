#!/usr/bin/env python3

import subprocess
import re
import sys
import platform
from collections import Counter

def main():
    """
    Analyzes running postgres processes and shows a counter of operations
    in a specific summary format.
    """
    system = platform.system()
    ps_command = None

    # --- Logic to get process information (reused from previous script) ---
    if system == "Linux":
        ps_command = ['ps', '-A', '-C', 'postgres', 'o', 'args=']
    elif system == "Darwin":
        try:
            pgrep_result = subprocess.run(
                ['pgrep', 'postgres'],
                capture_output=True,
                text=True,
                check=True
            )
            pids = pgrep_result.stdout.strip().split('\n')
            if not pids or not pids[0]:
                print("0")
                return
            ps_command = ['ps', '-p', ','.join(pids), '-o', 'args=']
        except (subprocess.CalledProcessError, FileNotFoundError):
            print("0")
            return
    else:
        print(f"Unsupported operating system for this script: {system}", file=sys.stderr)
        sys.exit(1)

    try:
        result = subprocess.run(
            ps_command,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            stderr_lines = result.stderr.strip().split('\n')
            only_no_such_process = all(
                'No such process' in line for line in stderr_lines if line
            )
            if not only_no_such_process:
                print(f"Error executing 'ps' (code {result.returncode}):", file=sys.stderr)
                print(result.stderr, file=sys.stderr)
                sys.exit(1)
    except FileNotFoundError as e:
        print(f"Error: 'ps' command not found: {e}", file=sys.stderr)
        sys.exit(1)

    process_lines = result.stdout.strip().split('\n')
    if process_lines and process_lines[0].strip() == 'COMMAND':
        process_lines = process_lines[1:]

    process_counts = Counter()

    for line in process_lines:
        if not line.startswith('postgres:'):
            continue
        cleaned_line = line.removeprefix('postgres:').strip()
        client_match = re.search(r'(\[local\]|\([0-9]+\))\s+(.*)', cleaned_line)
        if client_match:
            process_name = client_match.group(2)
        else:
            process_name = cleaned_line
        if process_name:
            process_counts[process_name] += 1

    # --- New output formatting logic ---
    if not process_counts:
        print("0")
        return

    total = sum(process_counts.values())
    output_parts = [str(total)]
    
    # Sort by operation name for a consistent and readable output
    for name, count in sorted(process_counts.items()):
        output_parts.append(f"{count} ({name}),")

    print(' '.join(output_parts))

if __name__ == "__main__":
    main()
