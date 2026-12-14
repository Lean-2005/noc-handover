import csv
import json
import multiprocessing as mp
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Tuple, Any

UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))
START_EPOCH = int(datetime(2026, 12, 7, 0, 0, tzinfo=UTC).timestamp())
INTERVAL_SEC = 300
TOTAL_INTERVALS = 576  # 48 hours


def parse_ts_to_slot(ts_str: str) -> int:
    dt = datetime(
        int(ts_str[0:4]), int(ts_str[5:7]), int(ts_str[8:10]),
        int(ts_str[11:13]), int(ts_str[14:16]), int(ts_str[17:19]),
        tzinfo=UTC
    )
    return (int(dt.timestamp()) - START_EPOCH) // INTERVAL_SEC


def slot_to_iso(slot: int) -> str:
    dt = datetime.fromtimestamp(START_EPOCH + slot * INTERVAL_SEC, tz=UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def load_metadata(cells_path: str, maint_path: str):
    cells = {}
    with open(cells_path, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            decomm_slot = None
            if row["decommissioned_at"]:
                decomm_slot = parse_ts_to_slot(row["decommissioned_at"])
            cells[row["cell_id"]] = {
                "cell_id": row["cell_id"],
                "site_id": row["site_id"],
                "cluster": row["cluster"],
                "vendor": row["vendor"],
                "band_mhz": int(row["band_mhz"]),
                "status": row["status"],
                "decomm_slot": decomm_slot,
            }

    maint_by_site = defaultdict(list)
    with open(maint_path, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            s_ist = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
            e_ist = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
            s_utc = s_ist.astimezone(UTC)
            e_utc = e_ist.astimezone(UTC)
            maint_by_site[row["site_id"]].append({
                "ticket": row["ticket"],
                "activity": row["activity"],
                "start_utc": s_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end_utc": e_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "start_ts": int(s_utc.timestamp()),
                "end_ts": int(e_utc.timestamp()),
            })
    return cells, dict(maint_by_site)


def worker_loop(worker_id: int, in_q: mp.Queue, out_q: mp.Queue, cells_meta: dict):
    cell_slots: Dict[str, Dict[int, tuple]] = defaultdict(dict)

    while True:
        batch = in_q.get()
        if batch is None:
            break
        for row in batch:
            seq, slot, cell_id, dl_bytes, prb, rrc, drops, attempts, avail = row
            existing = cell_slots[cell_id].get(slot)
            # R1: Highest ingest_seq wins
            if existing is None or seq > existing[0]:
                cell_slots[cell_id][slot] = (seq, dl_bytes, prb, rrc, drops, attempts, avail)

    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    down_intervals_by_cell = {}
    cell_summaries = {}
    sleeping_suspects = []
    timeline_grid = {}

    for cid, slots_map in cell_slots.items():
        meta = cells_meta[cid]
        is_charlie = meta["vendor"] == "CHARLIE"
        decomm_slot = meta["decomm_slot"]

        prev_dl = None
        cell_bytes = 0
        cell_prb_sum = 0.0
        cell_prb_cnt = 0

        day1_bytes = 0
        day2_bytes = 0
        day1_vol_by_tod = [0] * 288
        day1_rrc_by_tod = [0] * 288

        anomalous_silent_slots = []
        longest_silent_streak = 0
        cur_silent_streak = 0
        day2_full_avail_slots = 0

        down_runs = []
        cur_run_start = None
        cur_run_len = 0

        grid_chars = ["M"] * TOTAL_INTERVALS
        if decomm_slot is not None:
            for s in range(decomm_slot, TOTAL_INTERVALS):
                grid_chars[s] = "X"

        for s in range(TOTAL_INTERVALS):
            if decomm_slot is not None and s >= decomm_slot:
                if cur_run_len >= 2:
                    down_runs.append((cur_run_start, s - 1))
                cur_run_start = None
                cur_run_len = 0
                continue

            rec = slots_map.get(s)
            if rec is None:
                # R4: Missing row is not down
                if cur_run_len >= 2:
                    down_runs.append((cur_run_start, s - 1))
                cur_run_start = None
                cur_run_len = 0
                cur_silent_streak = 0
                continue

            seq, dl_bytes, prb, rrc, drops, attempts, avail = rec

            # R3: Running counter delta in chronological order
            if prev_dl is None:
                vol = 0
            elif dl_bytes >= prev_dl:
                vol = dl_bytes - prev_dl
            else:
                vol = dl_bytes
            prev_dl = dl_bytes

            cell_bytes += vol
            total_bytes += vol

            # R7 + Vendor CHARLIE 0-1 scale fix
            if prb is not None:
                norm_prb = prb * 100.0 if is_charlie else prb
                cell_prb_sum += norm_prb
                cell_prb_cnt += 1
                prb_sum += norm_prb
                prb_count += 1

            tod = s % 288
            if s < 288:
                day1_bytes += vol
                day1_vol_by_tod[tod] = vol
                day1_rrc_by_tod[tod] = rrc
            else:
                day2_bytes += vol
                if avail == 300:
                    day2_full_avail_slots += 1
                    # Sleeping check: healthy today, zero traffic/RRC today, but active at this exact time yesterday
                    if vol == 0 and rrc == 0 and attempts == 0 and (day1_vol_by_tod[tod] > 0 or day1_rrc_by_tod[tod] > 0):
                        anomalous_silent_slots.append(s)
                        cur_silent_streak += 1
                        if cur_silent_streak > longest_silent_streak:
                            longest_silent_streak = cur_silent_streak
                    else:
                        cur_silent_streak = 0
                else:
                    cur_silent_streak = 0

            # R4 & R5: Down check (avail_sec == 0)
            if avail == 0:
                grid_chars[s] = "D"
                if cur_run_len == 0:
                    cur_run_start = s
                cur_run_len += 1
            else:
                grid_chars[s] = "U"
                if cur_run_len >= 2:
                    down_runs.append((cur_run_start, s - 1))
                cur_run_start = None
                cur_run_len = 0

        if cur_run_len >= 2:
            down_runs.append((cur_run_start, TOTAL_INTERVALS - 1))

        down_intervals_by_cell[cid] = down_runs
        timeline_grid[cid] = "".join(grid_chars)

        if meta["status"] == "active" and (longest_silent_streak >= 12 or len(anomalous_silent_slots) >= 24):
            w_start = slot_to_iso(min(anomalous_silent_slots))
            w_end = slot_to_iso(max(anomalous_silent_slots) + 1)
            sleeping_suspects.append({
                "cell_id": cid,
                "site_id": meta["site_id"],
                "vendor": meta["vendor"],
                "band_mhz": meta["band_mhz"],
                "day1_traffic_gb": round(day1_bytes / 1e9, 3),
                "day2_traffic_gb": round(day2_bytes / 1e9, 3),
                "anomalous_silent_intervals": len(anomalous_silent_slots),
                "longest_silent_streak_min": longest_silent_streak * 5,
                "silent_window_utc": f"{w_start} to {w_end}",
                "evidence": (
                    f"Available (300s) for {day2_full_avail_slots}/288 intervals on Day 2, "
                    f"but carried 0 traffic & 0 RRC connections for {len(anomalous_silent_slots)} intervals "
                    f"({w_start} to {w_end}) when normally active on Day 1."
                ),
            })

        cell_summaries[cid] = {
            "cell_id": cid,
            "site_id": meta["site_id"],
            "vendor": meta["vendor"],
            "band_mhz": meta["band_mhz"],
            "status": meta["status"],
            "traffic_gb": round(cell_bytes / 1e9, 4),
            "avg_prb_pct": round(cell_prb_sum / cell_prb_cnt, 2) if cell_prb_cnt else None,
        }

    out_q.put({
        "total_bytes": total_bytes,
        "prb_sum": prb_sum,
        "prb_count": prb_count,
        "down_intervals_by_cell": down_intervals_by_cell,
        "cell_summaries": cell_summaries,
        "sleeping_suspects": sleeping_suspects,
        "timeline_grid": timeline_grid,
    })


def merge_site_incidents(down_by_cell: Dict[str, List[Tuple[int, int]]], cells_meta: dict, maint_by_site: dict):
    site_runs = defaultdict(list)
    for cid, runs in down_by_cell.items():
        site_id = cells_meta[cid]["site_id"]
        for s_start, s_end in runs:
            site_runs[site_id].append((s_start, s_end, cid))

    incidents = []
    for site_id, runs in sorted(site_runs.items()):
        runs.sort(key=lambda x: (x[0], x[1]))
        merged = []
        for s_start, s_end, cid in runs:
            if not merged:
                merged.append([s_start, s_end, {cid}])
            else:
                prev_start, prev_end, prev_cids = merged[-1]
                if s_start <= prev_end:
                    merged[-1][1] = max(prev_end, s_end)
                    prev_cids.add(cid)
                else:
                    merged.append([s_start, s_end, {cid}])

        windows = maint_by_site.get(site_id, [])
        for idx, (m_start, m_end, affected_cids) in enumerate(merged, 1):
            inc_start_ts = START_EPOCH + m_start * INTERVAL_SEC
            inc_end_ts = START_EPOCH + (m_end + 1) * INTERVAL_SEC

            matched_ticket = None
            for w in windows:
                if inc_start_ts >= w["start_ts"] and inc_end_ts <= w["end_ts"]:
                    matched_ticket = w["ticket"]
                    break

            incidents.append({
                "incident_id": f"INC-{site_id}-{idx:02d}",
                "site_id": site_id,
                "affected_cells": sorted(affected_cids),
                "start_utc": slot_to_iso(m_start),
                "end_utc": slot_to_iso(m_end + 1),
                "duration_min": (m_end - m_start + 1) * 5,
                "classification": "planned" if matched_ticket else "unplanned",
                "maintenance_ticket": matched_ticket,
            })

    return incidents


def run_pipeline(kpi_path: str, cells_path: str, maint_path: str, num_workers: int = 4) -> Dict[str, Any]:
    t0 = time.perf_counter()
    cells_meta, maint_by_site = load_metadata(cells_path, maint_path)

    unique_sites = sorted({m["site_id"] for m in cells_meta.values()})
    site_to_worker = {site: i % num_workers for i, site in enumerate(unique_sites)}

    in_queues = [mp.Queue(maxsize=64) for _ in range(num_workers)]
    out_queue = mp.Queue()

    workers = [
        mp.Process(target=worker_loop, args=(w, in_queues[w], out_queue, cells_meta))
        for w in range(num_workers)
    ]
    for p in workers:
        p.start()

    buffers = [[] for _ in range(num_workers)]
    batch_size = 512
    row_count = 0

    with open(kpi_path, "r", encoding="utf-8") as f:
        next(f)
        for line in f:
            row_count += 1
            parts = line.rstrip("\n").split(",")
            seq = int(parts[0])
            slot = parse_ts_to_slot(parts[1])
            cid = parts[2]
            dl_bytes = int(parts[3])
            prb = float(parts[4]) if parts[4] != "" else None
            rrc = int(parts[5])
            drops = int(parts[6])
            attempts = int(parts[7])
            avail = int(parts[8])

            site_id = cid.split("-")[0]
            w = site_to_worker[site_id]
            buffers[w].append((seq, slot, cid, dl_bytes, prb, rrc, drops, attempts, avail))
            if len(buffers[w]) >= batch_size:
                in_queues[w].put(buffers[w])
                buffers[w] = []

    for w in range(num_workers):
        if buffers[w]:
            in_queues[w].put(buffers[w])
        in_queues[w].put(None)

    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    down_by_cell = {}
    cell_summaries = {}
    sleeping_suspects = []
    timeline_grid = {}

    for _ in range(num_workers):
        res = out_queue.get()
        total_bytes += res["total_bytes"]
        prb_sum += res["prb_sum"]
        prb_count += res["prb_count"]
        down_by_cell.update(res["down_intervals_by_cell"])
        cell_summaries.update(res["cell_summaries"])
        sleeping_suspects.extend(res["sleeping_suspects"])
        timeline_grid.update(res["timeline_grid"])

    for p in workers:
        p.join()

    incidents = merge_site_incidents(down_by_cell, cells_meta, maint_by_site)
    elapsed = time.perf_counter() - t0
    rows_per_sec = round(row_count / elapsed, 1)

    planned_count = sum(1 for i in incidents if i["classification"] == "planned")
    unplanned_count = sum(1 for i in incidents if i["classification"] == "unplanned")

    return {
        "handover_ref": "NOC-7324",
        "metrics": {
            "total_rows_streamed": row_count,
            "workers": num_workers,
            "elapsed_sec": round(elapsed, 3),
            "rows_per_sec": rows_per_sec,
            "total_traffic_bytes": total_bytes,
            "total_traffic_gb": round(total_bytes / 1e9, 4),
            "network_avg_prb_pct": round(prb_sum / prb_count, 4) if prb_count else 0.0,
            "total_incidents": len(incidents),
            "planned_incidents": planned_count,
            "unplanned_incidents": unplanned_count,
            "sleeping_cells_count": len(sleeping_suspects),
        },
        "incidents": incidents,
        "sleeping_cells": sorted(sleeping_suspects, key=lambda x: x["cell_id"]),
        "cells": [cell_summaries[cid] for cid in sorted(cell_summaries.keys())],
        "timeline": {cid: timeline_grid[cid] for cid in sorted(timeline_grid.keys())},
    }


if __name__ == "__main__":
    w = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    result = run_pipeline("kpi_5min.csv", "cells.csv", "maintenance.csv", num_workers=w)
    print(json.dumps(result["metrics"], indent=2))
    print("\nSleeping Cells:")
    print(json.dumps(result["sleeping_cells"], indent=2))