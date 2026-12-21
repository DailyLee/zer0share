"""SW2014 membership from the legacy endpoint, isolated from graded membership."""

import time
from pathlib import Path

import pandas as pd
from loguru import logger

from zer0share.schema import SW_MEMBER_COLS

LEGACY_FIELDS = "index_code,index_name,con_code,con_name,in_date,out_date,is_new"
PAGE_SIZE = 2000


def _member_page(client, code, flag, offset):
    # The legacy endpoint has its own 200 requests/minute limit.
    for attempt in range(3):
        time.sleep(0.4)
        try:
            return client.index_member(
                index_code=code, is_new=flag, fields=LEGACY_FIELDS,
                limit=PAGE_SIZE, offset=offset,
            )
        except RuntimeError as exc:
            if "code=40203" not in str(exc) or attempt == 2:
                raise
            logger.warning(f"SW2014 {code}/{flag}: rate limit; retry in 30 seconds")
            time.sleep(30)


def fetch_members(client, *, staging_dir=None) -> pd.DataFrame:
    staging = Path(staging_dir) if staging_dir is not None else None
    if staging is not None:
        staging.mkdir(parents=True, exist_ok=False)
    levels = {}
    for level in ("L1", "L2", "L3"):
        frame = client.index_classify(src="SW2014", level=level)
        required = {"index_code", "industry_code", "industry_name", "parent_code"}
        if frame is None or frame.empty or not required.issubset(frame):
            raise ValueError(f"SW2014 {level} classification is missing or incomplete")
        frame = frame.copy()
        for column in ("industry_code", "parent_code"):
            frame[column] = frame[column].astype(str)
        if frame.industry_code.duplicated().any() or frame.index_code.duplicated().any():
            raise ValueError(f"SW2014 {level} classification has duplicate codes")
        levels[level] = frame
        if staging is not None:
            frame.to_parquet(staging / f"taxonomy-{level}.parquet", index=False)
    l1 = levels["L1"].set_index("industry_code")
    l2 = levels["L2"].set_index("industry_code")
    frames, empty_codes, counts = [], [], []
    leaves = levels["L3"].sort_values("index_code")
    for number, leaf in enumerate(leaves.itertuples(index=False), 1):
        if leaf.parent_code not in l2.index:
            raise ValueError(f"SW2014 L3 {leaf.index_code} lacks its L2 parent")
        parent = l2.loc[leaf.parent_code]
        if parent.parent_code not in l1.index:
            raise ValueError(f"SW2014 L2 {parent.index_code} lacks its L1 parent")
        root = l1.loc[parent.parent_code]
        members = []
        for flag in ("Y", "N"):
            offset, seen_pages = 0, set()
            while True:
                page = _member_page(client, leaf.index_code, flag, offset)
                if page is None:
                    raise ValueError(f"SW2014 {leaf.index_code}/{flag} returned no response")
                if staging is not None:
                    page.to_parquet(
                        staging / f"{leaf.index_code}-{flag}-{offset}.parquet", index=False,
                    )
                if page.empty:
                    break
                required = {"index_code", "con_code", "in_date", "out_date", "is_new"}
                if not required.issubset(page):
                    raise ValueError(f"SW2014 {leaf.index_code}/{flag} lacks membership fields")
                if not page.index_code.eq(leaf.index_code).all():
                    raise ValueError("legacy membership returned another industry")
                signature = tuple(pd.util.hash_pandas_object(page, index=False))
                if signature in seen_pages:
                    raise ValueError("legacy membership pagination repeated a page")
                seen_pages.add(signature)
                members.append(page)
                if len(page) < PAGE_SIZE:
                    break
                offset += len(page)
        count = sum(len(page) for page in members)
        counts.append({"l3_code": leaf.index_code, "raw_rows": count})
        if not members:
            empty_codes.append(leaf.index_code)
        else:
            frame = pd.concat(members, ignore_index=True)
            frame = frame.rename(columns={"con_code": "ts_code", "con_name": "name"})
            if "name" not in frame:
                frame["name"] = None
            for prefix, code, name in (
                ("l1", root.index_code, root.industry_name),
                ("l2", parent.index_code, parent.industry_name),
                ("l3", leaf.index_code, leaf.industry_name),
            ):
                frame[f"{prefix}_code"] = code
                frame[f"{prefix}_name"] = name
            frames.append(frame[SW_MEMBER_COLS])
        if number % 10 == 0 or number == len(leaves):
            logger.info(f"SW2014 membership: {number}/{len(leaves)} L3, "
                        f"raw_rows={sum(item['raw_rows'] for item in counts)}")
    if not frames:
        raise ValueError("SW2014 membership is empty; refusing to publish a successful snapshot")
    result = pd.concat(frames, ignore_index=True)
    if staging is not None:
        result.to_parquet(staging / "raw-members.parquet", index=False)
    for column in ("in_date", "out_date"):
        result[column] = result[column].astype("string").replace(r"^\s*$", pd.NA, regex=True)
        valid = result[column].dropna()
        if not valid.str.fullmatch(r"\d{8}").all():
            raise ValueError(f"SW2014 {column} is not YYYYMMDD")
        pd.to_datetime(valid, format="%Y%m%d", errors="raise")
    if result[["ts_code", "in_date"]].isna().any().any():
        raise ValueError("SW2014 membership has missing stock/date keys")
    # The N response follows Y, retaining a published removal when both contain a row.
    result = result.drop_duplicates(["ts_code", "l3_code", "in_date"], keep="last")
    invalid = result.out_date.notna() & result.out_date.le(result.in_date)
    rejected = result.loc[invalid].copy()
    if not rejected.empty:
        if staging is not None:
            rejected.to_parquet(staging / "rejected-intervals.parquet", index=False)
        logger.warning(f"SW2014: quarantined {len(rejected)} invalid effective intervals")
        result = result.loc[~invalid]
    if result.empty:
        raise ValueError("SW2014 membership has no valid effective intervals")
    result = result.sort_values(["ts_code", "in_date", "l3_code"]).reset_index(drop=True)
    result.attrs["source"] = {
        "classification": "SW2014", "endpoint": "index_member",
        "hierarchy_endpoint": "index_classify(src=SW2014)",
        "levels": {level: len(frame) for level, frame in levels.items()},
        "requested_l3_count": len(leaves), "empty_l3_codes": empty_codes,
        "membership_rows_by_l3": counts,
        "raw_rows": sum(item["raw_rows"] for item in counts),
        "rejected_interval_rows": len(rejected),
        "rejected_interval_policy": "quarantine_out_date_not_after_in_date_never_correct_dates",
        "raw_download_directory": str(staging.resolve()) if staging is not None else None,
        "availability_contract": "effective_history_publication_unverified",
    }
    return result
