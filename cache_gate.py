"""Shared guard for building the large in-memory caches.

The app keeps several big read-through caches (report PBP rows, player shot
events, full PBP, shifts). On the 512 MB Render instance, letting two of them
be built at the same time doubles the transient allocation of parsing and
JSON decoding, which is what pushes the process over the limit during a burst
of cold requests.

Serialising cache construction keeps the peak bounded without changing what
is cached or how much is retained. Nothing nested acquires this gate, so the
only cost is that simultaneous cold requests queue for a few seconds.
"""
import threading

COLD_LOAD = threading.Semaphore(1)
