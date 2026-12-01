"""Venues: one subpackage per data source or trading venue.

Each venue package keeps everything about that venue together: its live
feeds (``feed.py``), API clients and history importers. See ``registry`` for
how feeds are selected by name, and docs/extending.md for adding a venue.
"""
