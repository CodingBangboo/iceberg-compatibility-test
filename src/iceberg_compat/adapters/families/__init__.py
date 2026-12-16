"""Operation adapter families, one module per inventory category.

Each module defines ``FAMILY`` (the inventory category, e.g. ``"WRITE"``) and
``ADAPTERS`` (a tuple of adapter instances). `adapters/registry.py` discovers them;
nothing here needs editing when a family is added.
"""
