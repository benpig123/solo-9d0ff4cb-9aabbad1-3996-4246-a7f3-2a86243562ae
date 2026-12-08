"""Clock drift watch: detect wall-clock (CLOCK_REALTIME) drift against
CLOCK_BOOTTIME, with an uncertainty interval derived from the two boottime
reads that bracket the wall-clock read.
"""

__version__ = "0.1.0"
