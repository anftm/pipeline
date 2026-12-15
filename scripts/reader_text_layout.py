"""Reading order and offset mapping for existing positioned text layers."""

from __future__ import annotations

import copy
import re
import statistics

VERSION = "layout-v3"
MODES = {"auto", "horizontal-ltr", "horizontal-rtl", "vertical-rl", "vertical-lr"}


def validate_options(options):
    options = dict(options or {})
    if set(options) - {"writing_mode", "rotation", "join_soft_lines", "regions"}:
        raise ValueError("unknown OCR layout option")
    if options.get("writing_mode", "auto") not in MODES:
        raise ValueError("unsupported writing mode")
    if options.get("rotation", 0) not in (0, 90, 180, 270):
        raise ValueError("rotation must be 0, 90, 180 or 270 clockwise")
    if not isinstance(options.get("join_soft_lines", True), bool):
        raise ValueError("join_soft_lines must be boolean")
    for region in options.get("regions", []):
        _validate_region(region)
    rotated = [r for r in options.get("regions", []) if r.get("rotation", 0)]
    if rotated:
        _validate_recognition_coverage(options["regions"])
    return options


def _validate_region(region):
    box = region.get("box", [])
    if len(box) != 4 or not (0 <= box[0] < box[2] <= 1 and 0 <= box[1] < box[3] <= 1):
        raise ValueError("invalid layout region")
    if region.get("writing_mode", "auto") not in MODES:
        raise ValueError("invalid region writing mode")
    if region.get("rotation", 0) not in (0, 90, 180, 270):
        raise ValueError("invalid region recognition rotation")
    if "rotation" in region and region.get("writing_mode", "auto") not in {"auto", "horizontal-ltr"}:
        raise ValueError("rotated region recognition requires horizontal-ltr or auto")


def _validate_recognition_coverage(regions):
    for index, first in enumerate(regions):
        a = first["box"]
        for second in regions[index + 1:]:
            b = second["box"]
            if min(a[2], b[2]) > max(a[0], b[0]) + 1e-9 and min(a[3], b[3]) > max(a[1], b[1]) + 1e-9:
                raise ValueError("recognition regions must not overlap")
    area = sum((r["box"][2] - r["box"][0]) * (r["box"][3] - r["box"][1]) for r in regions)
    if abs(area - 1) > 1e-8:
        raise ValueError("rotated recognition regions require complete page coverage")


def map_point_back(x, y, clockwise):
    if clockwise == 90:
        return y, 1 - x
    if clockwise == 180:
        return 1 - x, 1 - y
    if clockwise == 270:
        return 1 - y, x
    return x, y


def map_box_back(box, clockwise):
    points = [map_point_back(x, y, clockwise) for x, y in
              ((box[0], box[1]), (box[2], box[1]), (box[2], box[3]), (box[0], box[3]))]
    return [min(x for x, y in points), min(y for x, y in points),
            max(x for x, y in points), max(y for x, y in points)]


def physical_ratio(block, width, height):
    b = block["b"]
    return (b[2] - b[0]) * width / max(1e-9, (b[3] - b[1]) * height)


def infer_mode(blocks, width, height):
    substantial = [b for b in blocks if len(b["t"].strip()) >= 3]
    if substantial and sum(physical_ratio(b, width, height) < .6 for b in substantial) / len(substantial) >= .75:
        return "vertical-rl", "geometry"
    return "horizontal-ltr", "default"


def gap_split(blocks, axis, minimum):
    """Find a whitespace cut crossed by no text block."""
    ordered = sorted(blocks, key=lambda b: (b["b"][axis], b["id"]))
    end = ordered[0]["b"][axis + 2]
    best = None
    for index, block in enumerate(ordered[1:], 1):
        gap = block["b"][axis] - end
        if gap >= minimum and (best is None or gap > best[0]):
            best = (gap, index)
        end = max(end, block["b"][axis + 2])
    if best:
        return ordered[:best[1]], ordered[best[1]:]
    return None


def tolerant_gap_split(blocks, axis, minimum, max_mass):
    """Find a gutter that only a few bridging blocks cross.

    Newspaper mastheads and overhanging headings can cross a real column
    gutter.  The strict splitter then gives up and reads row by row, which
    interleaves the columns.  Accept a cut when the total width crossing it
    stays below ``max_mass`` and both sides still hold text.
    """
    if len(blocks) < 4:
        return None
    edges = sorted({b["b"][axis] for b in blocks} | {b["b"][axis + 2] for b in blocks})
    best = None
    for left, right in zip(edges, edges[1:]):
        if right - left < minimum:
            continue
        candidate = _score_gutter(blocks, axis, left, right, max_mass)
        if candidate is not None and (best is None or candidate[0] < best[0]):
            best = candidate
    return best[1:] if best else None


def _gutter_blocks(blocks, axis, left, right):
    west = [b for b in blocks if b["b"][axis + 2] <= left]
    east = [b for b in blocks if b["b"][axis] >= right]
    crossing = [b for b in blocks if b not in west and b not in east]
    return west, east, crossing


def _row_count(group):
    centers = sorted((b["b"][1] + b["b"][3]) / 2 for b in group)
    return sum(1 for a, b in zip(centers, centers[1:]) if b - a > 1e-3) + 1


def _score_gutter(blocks, axis, left, right, max_mass):
    west, east, crossing = _gutter_blocks(blocks, axis, left, right)
    mass = sum(min(b["b"][axis + 2], right) - max(b["b"][axis], left) for b in crossing)
    if mass > max_mass or len(west) < 2 or len(east) < 2:
        return None
    # A gap between words in one row is not a column gutter.
    if _row_count(west) < 2 or _row_count(east) < 2:
        return None
    score = (round(mass, 6), len(crossing), -min(len(west), len(east)))
    return score, west, east, crossing


def groups(blocks, mode, width, height, depth=0):
    if not blocks:
        return []
    if mode.startswith("vertical"):
        return _vertical_groups(blocks, mode, width, height, depth)
    return _horizontal_groups(blocks, mode, width, height, depth)


def _split_groups(parts, mode, width, height, depth):
    return [group for part in parts for group in groups(part, mode, width, height, depth + 1)]


def _vertical_footer_split(blocks):
    # Retain separately printed page numbers at the end with their own offsets.
    footers = [b for b in blocks if b.get("detector_class") == 9 or
               b["t"].strip().isdigit() and b["b"][1] >= .94]
    body = [b for b in blocks if b not in footers]
    if footers and body and max(b["b"][3] for b in body) < min(b["b"][1] for b in footers):
        return body, footers
    return None


def _is_vertical_tier_cut(cut, column_width, width, height):
    upper, lower = cut
    gap = min(b["b"][1] for b in lower) - max(b["b"][3] for b in upper)
    separated_heading = gap >= 2 * column_width * width / height
    return all(len(part) >= 2 for part in cut) or separated_heading


def _vertical_groups(blocks, mode, width, height, depth):
    column_width = statistics.median(max(1e-6, b["b"][2] - b["b"][0]) for b in blocks)
    split = _vertical_footer_split(blocks)
    if split:
        body, footers = split
        return (groups(body, mode, width, height, depth + 1)
                + [[b] for b in sorted(footers, key=lambda b: b["b"][0])])
    # Read the entire upper tier before the lower tier, rather than interleaving columns.
    cut = gap_split(blocks, 1, max(.012, .6 * column_width * width / height)) if depth < 12 else None
    if cut and _is_vertical_tier_cut(cut, column_width, width, height):
        return _split_groups(cut, mode, width, height, depth)
    return _vertical_columns(blocks, mode)


def _vertical_columns(blocks, mode):
    # Group tall or single-character fragments sharing a column, not a row.
    columns = []
    for block in sorted(blocks, key=lambda b: (b["b"][0], b["b"][1], b["id"])):
        box = block["b"]
        for column in columns:
            left, right = column[0]["b"][0], column[0]["b"][2]
            overlap = min(right, box[2]) - max(left, box[0])
            if overlap >= .5 * min(right - left, box[2] - box[0]):
                column.append(block)
                break
        else:
            columns.append([block])
    columns.sort(key=lambda c: c[0]["b"][0], reverse=mode == "vertical-rl")
    return [sorted(c, key=lambda b: (b["b"][1], b["id"])) for c in columns]


def _horizontal_column_cut(blocks, line_height, width, height):
    single_glyph_row = (all(len(b["t"]) == 1 for b in blocks)
                        and max(b["b"][1] for b in blocks) - min(b["b"][1] for b in blocks) < .5 * line_height)
    if single_glyph_row:
        return None
    cut = gap_split(blocks, 0, max(.018, .8 * line_height * height / width))
    if cut:
        return (*cut, [])
    bridge = tolerant_gap_split(blocks, 0, max(.018, .25 * line_height * height / width), .12)
    if bridge:
        west, east, crossing = bridge
        body_top = min(b["b"][1] for b in west + east)
        # A bridge is a masthead band only if it sits entirely above both columns.
        if not crossing or all(b["b"][3] <= body_top for b in crossing):
            return bridge
    return None


def _horizontal_groups(blocks, mode, width, height, depth):
    if len(blocks) > 1 and depth < 12:
        line_height = statistics.median(max(1e-6, b["b"][3] - b["b"][1]) for b in blocks)
        cut = _horizontal_column_cut(blocks, line_height, width, height)
        if cut:
            west, east, crossing = cut
            if mode == "horizontal-rtl":
                west, east = east, west
            masthead = [sorted(crossing, key=lambda b: (b["b"][1], b["b"][0], b["id"]))] if crossing else []
            return masthead + _split_groups((west, east), mode, width, height, depth)
        # Wide headings may bridge columns: split off a distinctly separated
        # horizontal band, then reconsider columns inside each band.
        cut = gap_split(blocks, 1, max(.012, .7 * line_height))
        if cut:
            return _split_groups(cut, mode, width, height, depth)
    return _horizontal_rows(blocks, mode)


def _horizontal_rows(blocks, mode):
    rows = []
    for block in sorted(blocks, key=lambda b: (b["b"][1], b["b"][0], b["id"])):
        box = block["b"]
        if rows:
            anchor = rows[-1][0]["b"]
            overlap = min(anchor[3], box[3]) - max(anchor[1], box[1])
            if overlap >= .5 * min(anchor[3] - anchor[1], box[3] - box[1]):
                rows[-1].append(block)
                continue
        rows.append([block])
    return [[b for row in rows for b in sorted(row, key=lambda b: b["b"][0],
                                              reverse=mode == "horizontal-rtl")]]


def cjk(char):
    return bool(char and re.fullmatch(r"[\u3040-\u30ff\u3400-\u9fff\uf900-\ufaff]", char))


def _horizontal_gap(a, b, mode):
    return a[0] - b[2] if mode == "horizontal-rtl" else b[0] - a[2]


def soft_boundary(previous, current, group, mode):
    # Preserve punctuation and join only geometrically continuous CJK text.
    if not cjk(previous["t"][-1:]) or not cjk(current["t"][:1]):
        return False
    a, b = previous["b"], current["b"]
    if mode.startswith("vertical"):
        aw, bw = a[2] - a[0], b[2] - b[0]
        return (abs(a[0] - b[0]) < .25 * max(aw, bw)
                and 0 <= b[1] - a[3] <= .5 * max(aw, bw))
    if mode.startswith("horizontal") and len(previous["t"]) == len(current["t"]) == 1:
        h = max(a[3] - a[1], b[3] - b[1])
        gap = _horizontal_gap(a, b, mode)
        return abs(a[1] - b[1]) < .25 * h and 0 <= gap <= 1.25 * h
    if mode != "horizontal-ltr" or len(previous["t"]) < 4 or len(current["t"]) < 4:
        return False
    return _horizontal_soft_wrap(a, b, group)


def _horizontal_soft_wrap(a, b, group):
    ah, bh = a[3] - a[1], b[3] - b[1]
    left = min(x["b"][0] for x in group)
    right = max(x["b"][2] for x in group)
    return (0 <= b[1] - a[3] <= .6 * max(ah, bh)
            and abs(a[0] - left) <= .25 * ah and abs(b[0] - left) <= .25 * bh
            and abs(a[2] - right) <= .5 * ah
            and .75 <= ah / max(bh, 1e-9) <= 1.33)


def _vertical_title_separator(previous, current, width, height):
    proof = current.get("segmentation", {})
    before = previous.get("segmentation", {})
    index = current.get("segmentation_part")
    if (proof.get("profile") == "vertical-blank-sections-v2-title-spaces" and proof.get("accepted")
            and before == proof and type(index) is int and index > 0
            and previous.get("segmentation_part") == index - 1 and index < len(proof.get("parts", []))
            and proof["parts"][index].get("separator_before") == "　"):
        a, b = previous["b"], current["b"]
        column_width = min(a[2] - a[0], b[2] - b[0])
        if abs(a[0] - b[0]) < .25 * column_width and 0 < b[1] - a[3] < 1.6 * column_width * width / height:
            return "　"
    return None


def inline_boundary(previous, current, mode, width, height):
    if mode.startswith("vertical"):
        return _vertical_title_separator(previous, current, width, height)
    a, b = previous["b"], current["b"]
    overlap = min(a[3], b[3]) - max(a[1], b[1])
    row_height = min(a[3] - a[1], b[3] - b[1])
    if overlap < .5 * row_height:
        return None
    gap = _horizontal_gap(a, b, mode)
    if gap < -.25 * row_height * height / width or gap > 1.5 * row_height * height / width:
        return None
    left, right = previous["t"][-1], current["t"][0]
    if (cjk(left) or left in "，。！？；：、」』）") and cjk(right):
        return ""
    if cjk(left) and right in "，。！？；：、」』）":
        return ""
    return " "


def _page_direction(working, width, height, options):
    mode = options.get("writing_mode", "auto")
    inferred, evidence = infer_mode(working, width, height)
    mode = inferred if mode == "auto" else mode
    evidence = evidence if options.get("writing_mode", "auto") == "auto" else "override"
    review = []
    if evidence == "default":
        review.append("reading-direction-assumed-ltr")
    if mode.startswith("vertical"):
        review.append("vertical-recognition-needs-sample-validation")
    if mode == "horizontal-rtl" and any(len(b["t"]) > 1 for b in working):
        review.append("within-block-character-order-unverified")
    return mode, evidence, review


def _explicit_partitions(remaining, regions, mode, width, height):
    partitions = []
    for region in regions:
        x0, y0, x1, y1 = region["box"]
        selected = [b for b in remaining if x0 <= (b["b"][0] + b["b"][2]) / 2 <= x1
                    and y0 <= (b["b"][1] + b["b"][3]) / 2 <= y1]
        remaining = [b for b in remaining if b not in selected]
        region_mode = region.get("writing_mode", mode)
        if region_mode == "auto":
            region_mode = infer_mode(selected, width, height)[0]
        partitions.append((selected, region_mode))
    return partitions, remaining


def _section_partitions(remaining, mode, options):
    if not options.get("regions") and all(type(b.get("section")) is int for b in remaining):
        sections = sorted({b["section"] for b in remaining}, reverse=mode in {"vertical-rl", "horizontal-rtl"})
        return [([b for b in remaining if b["section"] == section], mode) for section in sections]
    return [(remaining, mode)]


def _page_partitions(working, mode, options, width, height, review):
    folios = [b for b in working if b.get("detector_class") == 9]
    body = [b for b in working if b not in folios]
    partitions, remaining = _explicit_partitions(body, options.get("regions", []), mode, width, height)
    if remaining:
        partitions.extend(_section_partitions(remaining, mode, options))
        if options.get("regions"):
            review.append("blocks-outside-explicit-regions")
    if folios:
        partitions.append((folios, "horizontal-ltr"))
    return partitions


def _reading_groups(partitions, width, height):
    for partition, mode in partitions:
        for group in groups(partition, mode, width, height):
            yield group, mode


def _separator(previous, block, group, mode, width, height, options):
    if not previous:
        return "region", "\n\n"
    inline = inline_boundary(previous, block, mode, width, height)
    if inline is not None:
        return "inline", inline
    if options.get("join_soft_lines", True) and soft_boundary(previous, block, group, mode):
        return "soft-line", ""
    return "line", "\n"


def _render_groups(reading_groups, width, height, options, include_writing_modes):
    text, spans, ordered, boundaries = "", [], [], []
    group_index = 0
    for group, mode in reading_groups:
        previous = None
        for block in group:
            if text:
                kind, separator = _separator(previous, block, group, mode, width, height, options)
                boundaries.append({"offset": len(text), "kind": kind, "separator": separator})
                text += separator
            start = len(text)
            text += block["t"]
            spans.append({"start": start, "end": len(text), "block": block["id"],
                          "box": block["b"], "precision": "block", "region": group_index,
                          **({"writing_mode": mode} if include_writing_modes else {})})
            ordered.append(block)
            previous = block
        group_index += 1
    return text, ordered, spans, boundaries, group_index


def arrange(blocks, width, height, options=None, *, include_writing_modes=False):
    options = validate_options(options)
    original = copy.deepcopy(blocks)
    working = [{**copy.deepcopy(b), "id": index} for index, b in enumerate(blocks) if b.get("t")]
    mode, evidence, review = _page_direction(working, width, height, options)
    partitions = _page_partitions(working, mode, options, width, height, review)
    text, ordered, spans, boundaries, group_index = _render_groups(
        _reading_groups(partitions, width, height), width, height, options, include_writing_modes)
    return {"text": text, "blocks": ordered, "raw_blocks": original, "text_spans": spans,
            "layout": {"version": VERSION, "writing_mode": mode, "evidence": evidence,
                       "review": review, "regions": group_index, "boundaries": boundaries,
                       "offset_unit": "unicode-codepoint", "mapping_precision": "block"}}


def _restore_block_coordinates(block, clockwise):
    block["b"] = map_box_back(block["b"], clockwise)
    if "q" in block:
        block["q"] = [list(map_point_back(x, y, clockwise)) for x, y in block["q"]]
    if block.get("fraction_bar_evidence"):
        proof = block["fraction_bar_evidence"]
        proof["recognition_bar_box"] = list(proof["bar_box"])
        proof["recognition_rotation_clockwise"] = clockwise
        proof["bar_box"] = map_box_back(proof["bar_box"], clockwise)
        proof["box"] = map_box_back(proof["box"], clockwise)


def _restore_table_coordinates(table, clockwise):
    # Logical row/column numbers stay in reading order. Axes are qualified
    # by their rotation; cells and polygons map to original page pixels.
    table["grid_rotation_clockwise"] = clockwise
    table["grid_box"] = list(table["box"])
    table["box"] = map_box_back(table["box"], clockwise)
    for cell in table["cells"]:
        cell["box"] = map_box_back(cell["box"], clockwise)
        if cell.get("dot_leader"):
            cell["dot_leader"]["boxes"] = [map_box_back(box, clockwise) for box in cell["dot_leader"]["boxes"]]
    for edge in table.get("review", []):
        if "segments" in edge:
            edge["segments"] = [[*map_point_back(x0, y0, clockwise), *map_point_back(x1, y1, clockwise)]
                                for x0, y0, x1, y1 in edge["segments"]]


def restore_coordinates(payload, clockwise):
    if not clockwise:
        return payload
    for field in ("blocks", "raw_blocks"):
        for block in payload[field]:
            _restore_block_coordinates(block, clockwise)
    for span in payload["text_spans"]:
        span["box"] = map_box_back(span["box"], clockwise)
    for table in payload["layout"].get("tables", []):
        _restore_table_coordinates(table, clockwise)
    for fraction in payload["layout"].get("fractions", []):
        fraction["recognition_box"] = list(fraction["box"])
        fraction["recognition_bar_box"] = list(fraction["bar_box"])
        fraction["recognition_rotation_clockwise"] = clockwise
        fraction["box"] = map_box_back(fraction["box"], clockwise)
        fraction["bar_box"] = map_box_back(fraction["bar_box"], clockwise)
    payload["layout"]["rotation_clockwise"] = clockwise
    return payload
