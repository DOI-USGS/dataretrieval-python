"""Internal service-neutral HTTP transport and execution policy.

The modules in this package implement reusable client lifecycle, authentication,
pagination, retry, response aggregation, progress, and sync-dispatch behavior.
Service and protocol adapters consume these components; this package is not a
public framework API.
"""
