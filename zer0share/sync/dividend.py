"""Ex-date corporate action partitions with bounded refresh and atomic writes."""

import os
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from zer0share import dateutil
from zer0share.storage import DailyPartitionStore
from zer0share.sync._jobs import DailySyncJob


class DividendStore(DailyPartitionStore):
    refresh_from: str | None = None

    def exists(self, date):
        if self.refresh_from is not None and date >= self.refresh_from:
            return False
        return super().exists(date)

    def write(self, date, frame):
        directory = self._dir / f"date={date}"
        directory.mkdir(parents=True, exist_ok=True)
        temporary = directory / f".{uuid4().hex}.tmp"
        try:
            pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), temporary)
            os.replace(temporary, directory / "data.parquet")
        finally:
            temporary.unlink(missing_ok=True)


class DividendSyncJob(DailySyncJob):
    def run(self, rt, start_date=None, end_date=None):
        # Later pay/list-date corrections must not be lost behind an immutable-date skip.
        if start_date is None:
            last = rt.meta.get_last_date(self.spec.name)
            if last is not None:
                start_date = dateutil.add_days(last, -90)
                self.store.refresh_from = start_date
        try:
            return super().run(rt, start_date, end_date)
        finally:
            self.store.refresh_from = None
