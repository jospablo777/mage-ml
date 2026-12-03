"""
The peak memory of a command, as the kernel counted it: the command runs under a small
Python process that reads its children's maximum resident set size once it ends.
"""
import subprocess
import sys

_WRAPPER = '''
import resource, subprocess, sys
code = subprocess.call(sys.argv[1:], stdout=subprocess.DEVNULL)
peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
# Bytes on macOS, kilobytes on Linux.
print(code, peak if sys.platform == 'darwin' else peak * 1024)
'''


def peak_memory(command, timeout=600):
    """Runs `command` (its output thrown away); its exit code, peak memory in bytes and
    standard error."""
    result = subprocess.run([sys.executable, '-c', _WRAPPER, *map(str, command)],
                            capture_output=True, text=True, timeout=timeout)
    code, peak = result.stdout.split()[-2:]
    return int(code), int(peak), result.stderr
