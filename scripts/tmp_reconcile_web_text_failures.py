#!/usr/bin/env python3
"""Temporary exact cleanup of stale verified Web HTML and Text Markdown failure notices."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets

from scripts.reader_stream_checkpoint_cas import ConditionalCheckpointStore

BUCKET = "vomebook/reader-assets-v2"
HTML_PATH = "documents/web/html/index.json"
TEXT_PATH = "documents/text/index.json"
EXPECTED_HTML_PARENT_SHA256 = "d9f524b1cbed339b8c603d917d14ec3972cd1c5db69e4fe343ed247718a94d31"
EXPECTED_TEXT_PARENT_SHA256 = "46aa1f3bd940b3b0f215c6231b8538a5a196ec9476236262516c17829caf3d36"

EXPECTED_HTML_FAILURE = {'error': 'output_budget',
 'extension': 'html',
 'key': 'VoiceOfML/MLMRL-Hub\x00000658/1870520043_7567_中国考茨基——Liuyuxi1948的“迷药”_其他讨论_水上生活_马列之声_2018_12_06_上午8_47_26.html',
 'path': '000658/1870520043_7567_中国考茨基——Liuyuxi1948的“迷药”_其他讨论_水上生活_马列之声_2018_12_06_上午8_47_26.html',
 'profile': 'web-utf8-typography-v4',
 'profile_upgrade_hold': True,
 'repo': 'VoiceOfML/MLMRL-Hub',
 'source_revision': '181a06a860c3a1143bdec05c0a6fa84505889cfb',
 'source_sha256': 'ccc48863d9f5d6449489bbd2ac3a6a7644cf881df05b35dffb22337d50ea64d5'}



EXPECTED_HTML_ROUTE = {'bucket': 'vomebook/reader-assets-v2',
 'bytes': 6296486,
 'checkpointed_at': '2026-10-22T16:30:00.939454+00:00',
 'extension': 'html',
 'key': 'VoiceOfML/MLMRL-Hub\x00000658/1870520043_7567_中国考茨基——Liuyuxi1948的“迷药”_其他讨论_水上生活_马列之声_2018_12_06_上午8_47_26.html',
 'manifest': 'documents/web/html/36f11726e3cbd11fdbaa22b20a5735cc6298169514febe567fcd05277455fccc/document-manifest.json',
 'mode': 'document-stream',
 'object': 'documents/web/html/36f11726e3cbd11fdbaa22b20a5735cc6298169514febe567fcd05277455fccc/document.html',
 'path': '000658/1870520043_7567_中国考茨基——Liuyuxi1948的“迷药”_其他讨论_水上生活_马列之声_2018_12_06_上午8_47_26.html',
 'profile': 'web-utf8-typography-v4',
 'repo': 'VoiceOfML/MLMRL-Hub',
 'sha256': 'f2d9ebb3212da7e155b5ac540a363cd65a82a3055a4f4b5ad5cefb1b2918718f',
 'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a',
 'source_sha256': 'ccc48863d9f5d6449489bbd2ac3a6a7644cf881df05b35dffb22337d50ea64d5'}



EXPECTED_HTML_MANIFEST = {'bytes': 6296486,
 'kind': 'web-document-stream',
 'path': 'document.html',
 'sha256': 'f2d9ebb3212da7e155b5ac540a363cd65a82a3055a4f4b5ad5cefb1b2918718f',
 'source_extension': 'html',
 'source_sha256': 'ccc48863d9f5d6449489bbd2ac3a6a7644cf881df05b35dffb22337d50ea64d5',
 'version': 1}



EXPECTED_TEXT_FAILURES = [{'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/original/1X/afeacde76daa1e6be13d1969103ab7d675bf042d.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000373/1870520043_4563_赤眉：路线上引向机会主义，理论上背叛马列毛主义——中国社会性质之根本分歧及其由来.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/original/1X/decae3fef5cabe55516111bfda618e43009cba7b.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4586_吴晟：中修帝国主义的垄断状况——以几个行业作为案例来“解剖麻雀”.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/optimized/2X/e/e53620f24035d67c0bba634700fb63783cbd68e6_2_690x477.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4587_吴戈：无产者联合起来，反对帝国主义战争，争取社会主义共同未来！——_马列毛主义者在“统独”问题上的主张.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/original/1X/9ce18cd41afad4af0c7fd876f61f341f100bbb3e.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4589_张角：《社会主义政治经济学》导言.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/original/1X/8d580f4120a0a198b4c464950072163cffbbb612.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4591_张角：旧题新解——马列毛主义辩证法永恒的魅力.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/optimized/1X/a27eeda826a6e0985c876089b8013f1f2f89598a_2_690x232.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4594_张角：略论无产阶级专政的政体问题.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/optimized/1X/520874bd4a8ab54ab2b7b042afb5046638ee625a_2_279x250.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4596_张角：实践与认识之间的多次反复是如何产生的？（二）.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/original/1X/4668a2e66578ea1c3ea244fbe4cada3b5fad4619.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4597_张角：实践与认识之间的多次反复是如何产生的？.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://bu2021.xyz/uploads/default/optimized/1X/73cdc660882fc842e28d8332f8e8c3ae4a24c982_2_690x249.jpeg',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4598_张角：我们时代的阶级斗争——马列毛主义的革命斗争理论.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'},
 {'error': 'ValueError: Markdown resource error: external or absolute image reference: '
           'https://longlivemarxleninmaoism2022.ml/letter_avatar_proxy/v4/letter/%E5%88%97/f17d59/90.png',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4605_马列毛主义政体国体学说论文集——知行合一的统一体.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'source_revision': '06527a7019d61acc986be78b6e0e828ebf1d027a'}]



EXPECTED_TEXT_NATIVE_DIRECT = [{'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000373/1870520043_4563_赤眉：路线上引向机会主义，理论上背叛马列毛主义——中国社会性质之根本分歧及其由来.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 59115,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '6a5e6636980ae9978ee5b39eeba0cc9eef0e9ab39e29b9f8017cb368f38b39a0'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4586_吴晟：中修帝国主义的垄断状况——以几个行业作为案例来“解剖麻雀”.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 8432,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '0364b0ea70bf3f914be581aa7937277aecf4e0d9ac1d19c56d41568d2dd46959'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4587_吴戈：无产者联合起来，反对帝国主义战争，争取社会主义共同未来！——_马列毛主义者在“统独”问题上的主张.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 11357,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '710d12c15f417868ebcd94d8f3119fc0e4af20887b60acbb673233a75df846d6'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4589_张角：《社会主义政治经济学》导言.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 6838,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '777e367725abdd55381937fed2ae22bcf0871679783dd96ec0c14a6582afb7fd'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4591_张角：旧题新解——马列毛主义辩证法永恒的魅力.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 11203,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': 'f1762f0137ba58f56d25e781b664cb3718b0eb258ea164acdc5728a9cfa2dce0'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000376/1870520043_4594_张角：略论无产阶级专政的政体问题.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 52587,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '7cc36b4799bda9e0890ba06903f0aa6cabb846f30e0b58a14637c2d061e97135'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4596_张角：实践与认识之间的多次反复是如何产生的？（二）.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 4118,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': 'a4e8e73d3d8ffcf2a58f5770280103ed581dd08e632c668941501b3b58a09b91'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4597_张角：实践与认识之间的多次反复是如何产生的？.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 9686,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '7c2bb16425cb71a78987dd32de13444a6ed7232844881ec5c1bef5b97ff238dd'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4598_张角：我们时代的阶级斗争——马列毛主义的革命斗争理论.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 31873,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': '4f6e64a92870ddc1db088ffe8412dc25664fe5debcb8cdff2b6c88bc0aad6527'},
 {'extension': 'md',
  'key': 'VoiceOfML/MLMRL-Hub\x00000377/1870520043_4605_马列毛主义政体国体学说论文集——知行合一的统一体.md',
  'profile': 'strict-utf8-bom-v1-markdown-images-v1',
  'proof': 'strict-utf8-object-v1',
  'source_bytes': 3679,
  'source_encoding': 'utf-8',
  'source_revision': '7b5d3980cc441e0eaf320038c2f40d5c2fcd81bb',
  'source_sha256': 'badad9956ea6087851ac5c620749dd28140335864808d9df5640ed84e42169ed'}]



EXPECTED_TEXT_FAILURE_KEYS = {entry["key"] for entry in EXPECTED_TEXT_FAILURES}
EXPECTED_TEXT_NATIVE_DIRECT_BY_KEY = {entry["key"]: entry for entry in EXPECTED_TEXT_NATIVE_DIRECT}


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _encoded(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")


def _read_exact(store, path, expected_sha, kind):
    snapshot = store.read(BUCKET, path)
    if snapshot.raw is None or snapshot.raw_sha256 is None or snapshot.etag is None:
        raise RuntimeError(path + " is missing")
    if snapshot.raw_sha256 != expected_sha:
        raise RuntimeError(path + " parent SHA-256 differs; inspect before any cleanup")
    value = snapshot.value
    if value.get("version") != 1 or value.get("kind") != kind:
        raise RuntimeError(path + " contract differs")
    if value.get("checkpoint_operation") is None:
        raise RuntimeError(path + " checkpoint_operation is missing")
    return snapshot


def _write_verified(store, path, updated, snapshot, summary, *, count_field):
    before_count = len(snapshot.value.get(count_field, []))
    if len(updated.get(count_field, [])) != before_count:
        raise RuntimeError(path + " route count changed unexpectedly")
    target_raw = _encoded(updated)
    summary["target_checkpoint_operation"] = updated["checkpoint_operation"]
    summary["target_sha256"] = _sha(target_raw)
    summary["failures_before"] = len(snapshot.value.get("failures", []))
    summary["failures_after"] = len(updated.get("failures", []))
    summary[count_field + "_count"] = before_count
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    if summary["apply"] is not True:
        return summary
    outcome = store.write_once(BUCKET, path, updated, snapshot.etag,
                               operation_id=updated["checkpoint_operation"])
    after = store.read(BUCKET, path)
    if after.raw is None or after.raw_sha256 != summary["target_sha256"] or after.value != updated:
        raise RuntimeError(path + " cleanup readback differs")
    summary["outcome"] = outcome
    summary["verified"] = True
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    return summary


def reconcile_html(store, apply):
    snapshot = _read_exact(store, HTML_PATH, EXPECTED_HTML_PARENT_SHA256, "web-document-stream-index")
    value = snapshot.value
    if value.get("failures") != [EXPECTED_HTML_FAILURE]:
        raise RuntimeError("HTML canonical failure notice set differs")
    files = value.get("files", [])
    if len(files) != 1799:
        raise RuntimeError("HTML canonical file count differs")
    by_key = {entry.get("key"): entry for entry in files if isinstance(entry, dict)}
    if len(by_key) != len(files) or by_key.get(EXPECTED_HTML_FAILURE["key"]) != EXPECTED_HTML_ROUTE:
        raise RuntimeError("HTML current target route differs from the verified route")
    if (EXPECTED_HTML_ROUTE["source_sha256"] != EXPECTED_HTML_FAILURE["source_sha256"]
            or EXPECTED_HTML_ROUTE["profile"] != EXPECTED_HTML_FAILURE["profile"]
            or EXPECTED_HTML_ROUTE["source_revision"] == EXPECTED_HTML_FAILURE["source_revision"]):
        raise RuntimeError("HTML route does not prove a newer verified source profile")
    manifest_raw = store.store.read_bytes(BUCKET, EXPECTED_HTML_ROUTE["manifest"])
    manifest = json.loads(manifest_raw)
    if (manifest.get("bytes") != EXPECTED_HTML_ROUTE["bytes"]
            or manifest.get("sha256") != EXPECTED_HTML_ROUTE["sha256"]
            or manifest.get("source_sha256") != EXPECTED_HTML_ROUTE["source_sha256"]
            or manifest.get("source_extension") != "html"
            or manifest.get("kind") != "web-document-stream"
            or manifest.get("path") != "document.html"):
        raise RuntimeError("HTML target manifest differs from the verified route")
    object_raw = store.store.read_bytes(BUCKET, EXPECTED_HTML_ROUTE["object"])
    if len(object_raw) != EXPECTED_HTML_ROUTE["bytes"] or _sha(object_raw) != EXPECTED_HTML_ROUTE["sha256"]:
        raise RuntimeError("HTML target document readback differs from the verified route")
    updated = {**value, "failures": [], "checkpoint_operation": secrets.token_hex(16)}
    summary = {
        "kind": "reconcile-verified-html-stale-failure",
        "apply": apply,
        "path": HTML_PATH,
        "parent_sha256": snapshot.raw_sha256,
        "parent_checkpoint_operation": value.get("checkpoint_operation"),
        "removed_failure": EXPECTED_HTML_FAILURE,
        "verified_route": {
            "key": EXPECTED_HTML_ROUTE["key"],
            "profile": EXPECTED_HTML_ROUTE["profile"],
            "source_revision": EXPECTED_HTML_ROUTE["source_revision"],
            "source_sha256": EXPECTED_HTML_ROUTE["source_sha256"],
            "object": EXPECTED_HTML_ROUTE["object"],
            "sha256": EXPECTED_HTML_ROUTE["sha256"],
            "bytes": EXPECTED_HTML_ROUTE["bytes"],
            "manifest": EXPECTED_HTML_ROUTE["manifest"],
        },
    }
    return _write_verified(store, HTML_PATH, updated, snapshot, summary, count_field="files")


def reconcile_text(store, apply):
    snapshot = _read_exact(store, TEXT_PATH, EXPECTED_TEXT_PARENT_SHA256, "text-document-stream-index")
    value = snapshot.value
    failures = value.get("failures", [])
    if failures != EXPECTED_TEXT_FAILURES:
        raise RuntimeError("Text canonical failure notice set differs")
    files = value.get("files", [])
    if len(files) != 814:
        raise RuntimeError("Text canonical file count differs")
    file_keys = {entry.get("key") for entry in files if isinstance(entry, dict)}
    if file_keys.intersection(EXPECTED_TEXT_FAILURE_KEYS):
        raise RuntimeError("Text failure key still has a converted route entry")
    direct = value.get("native_direct", [])
    if len(direct) != 15150:
        raise RuntimeError("Text native_direct count differs")
    by_key = {entry.get("key"): entry for entry in direct if entry.get("key") in EXPECTED_TEXT_FAILURE_KEYS}
    if len(by_key) != 10:
        raise RuntimeError("Text current native_direct routes differ")
    for failure in EXPECTED_TEXT_FAILURES:
        key = failure["key"]
        entry = by_key.get(key)
        expected = EXPECTED_TEXT_NATIVE_DIRECT_BY_KEY[key]
        if entry != expected:
            raise RuntimeError("Text native_direct route differs for " + key)
        if (entry.get("proof") != "strict-utf8-object-v1"
                or entry.get("profile") != failure.get("profile")
                or entry.get("source_encoding") != "utf-8"
                or entry.get("source_revision") == failure.get("source_revision")):
            raise RuntimeError("Text native_direct proof does not supersede the failure for " + key)
    updated = {**value, "failures": [], "checkpoint_operation": secrets.token_hex(16)}
    summary = {
        "kind": "reconcile-verified-text-stale-failure",
        "apply": apply,
        "path": TEXT_PATH,
        "parent_sha256": snapshot.raw_sha256,
        "parent_checkpoint_operation": value.get("checkpoint_operation"),
        "removed_failure_count": len(failures),
        "removed_failure_keys": [entry["key"] for entry in failures],
        "verified_native_direct": EXPECTED_TEXT_NATIVE_DIRECT,
    }
    return _write_verified(store, TEXT_PATH, updated, snapshot, summary, count_field="files")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=("html", "text"), required=True)
    parser.add_argument("--apply", choices=("true", "false"), default="false")
    args = parser.parse_args()
    store = ConditionalCheckpointStore()
    apply = args.apply == "true"
    if args.target == "html":
        reconcile_html(store, apply)
    else:
        reconcile_text(store, apply)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
