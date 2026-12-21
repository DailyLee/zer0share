"""Explicit SW2014 backfill; never replace the existing graded member snapshot."""

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pandas as pd
from loguru import logger

from zer0share.sync._jobs import SyncJob


class Sw2014MemberSyncJob(SyncJob):
    table_name = "sw2014_member"
    supports_date_range = False

    def __init__(self, fetch, directory: Path):
        self.fetch = fetch
        self.directory = directory

    def run(self, rt, start_date=None, end_date=None):
        if start_date is not None or end_date is not None:
            raise ValueError("SW2014 membership is a full historical snapshot, not a date range")
        frame = self.fetch(staging_dir=self.directory / "downloads" / uuid4().hex)
        if frame.empty:
            raise ValueError("SW2014 membership is empty")
        source = frame.attrs.get("source", {})
        self.directory.mkdir(parents=True, exist_ok=True)
        temporary = self.directory / f".data-{uuid4().hex}.parquet"
        try:
            frame.to_parquet(temporary, index=False)
            checked = pd.read_parquet(temporary)
            if not checked.equals(frame):
                raise ValueError("SW2014 snapshot round-trip verification failed")
            os.replace(temporary, self.directory / "data.parquet")
        finally:
            if temporary.exists():
                temporary.unlink()
        receipt = {
            **source, "rows": len(frame), "stocks": frame.ts_code.nunique(),
            "file_sha256": hashlib.sha256(
                (self.directory / "data.parquet").read_bytes()
            ).hexdigest(),
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "first_in_date": str(frame.in_date.min()),
            "last_in_date": str(frame.in_date.max()),
        }
        receipt_path = self.directory / f"sync-{uuid4().hex}.json"
        receipt_path.write_text(json.dumps(receipt, ensure_ascii=False, indent=2), encoding="utf-8")
        rt.meta.update_last_date(self.table_name, rt.calendar.today())
        logger.info(f"SW2014 membership published: {len(frame)} rows, "
                    f"{frame.ts_code.nunique()} stocks; receipt={receipt_path}")
