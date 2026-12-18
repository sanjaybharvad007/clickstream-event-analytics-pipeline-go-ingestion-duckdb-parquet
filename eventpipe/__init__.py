"""Batch side of the pipeline: raw segments -> deduplicated Parquet -> analytics tables -> dashboard."""
__version__ = "1.0.0"

SESSION_GAP_MS = 30 * 60 * 1000          # the same constant as simulate.SessionGap in the Go code
EVENT_TYPES = ("page_view", "product_view", "add_to_cart", "purchase")
