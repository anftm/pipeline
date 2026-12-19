#!/usr/bin/env python3
"""Temporary exact cleanup of locally reproduced ebook profile failures."""

from __future__ import annotations

import argparse
import hashlib
import json

try:
    from .reader_bucket_store import HubBucketStore, retry_read
    from .reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile
except ImportError:
    from reader_bucket_store import HubBucketStore, retry_read
    from reader_chapter_profiles import ebook_profile_upgrade, ebook_upgrade_profile


BUCKET = "vomebook/reader-assets-v2"
VERIFIED = {'azw3': {'VoiceOfML/MLMRL-Hub\x00000764/1870520043_8670_马克思主义研究资料_资本论_版本及传播研究_ePUBw_COM_杨金海_Z_Library.azw3': '734031531e193b9c0f8893ed6fa696c4bcba6e69840d37a87a610e286b494580',
          'VoiceOfML/MLMRL-Hub\x00000772/1870520043_8765_巴尔扎克精选集16册_傅雷经典译本_包括夏倍上校_奥诺丽纳_禁治产_亚尔培_Z_Library.azw3': '216386e8b01113f086f9d68bc6010f2ff740f667ac4627f854754089c6e2e10d',
          'VoiceOfML/MLMRL-Hub\x00000846/1870520043_9577_艺术的阴谋.azw3': '5652e81f99f7628f466d7004a295637b19684668648d36d9b8ed57142e78f3a7',
          'VoiceOfML/MLMRL-Hub\x00000851/1870520043_9625_毛泽东的诗词_人生和思想_国外毛泽东研究译丛_第二辑_国外毛泽东研究_Z_Library.azw3': '19f0c14a29d0c386de3e155eef9571e41e15f53e08f6c0d3e5cf4e7033f0b532'},
 'epub': {'VoiceOfML/MLMRL-Hub\x00000636/1870520043_7337_中华民国史（套装16册）.epub': 'ca494a6c184eb42212f3471ec6b0fc65ef59306b734c7f55465d8ca17b263e37',
          'VoiceOfML/MLMRL-Hub\x00000906/1870520043_10369_非平面_哥伦比亚大学首部漫画形式的博士论文_包揽多项国际大奖_@sharebooks4you_.epub': '35f7f54cc9b73a2fe089677db32337882d76797ab646d352786063ce32d316e8',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/IT（信息技术）/IT/软件开发/(其它)/Joel Spolsky：Joel on Software@2004.epub': '6ef74a3afb426673eca445ca6821e7525b251c9c6c4785f41f39150943201b2d',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/IT（信息技术）/IT/黑客文化与开源文化/Steven Levy：黑客——计算机革命的英雄 (25周年纪念版).epub': 'e31bf7f70528c643d327d650868d6d7c146877cef5332dc99f1dd1428883841e',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/sync/科普/生命科学/生物分类学/牛津通识读本：Viruses@2011 (第1版).epub': '040c50f2d9522d8a6fa31f5550d93bdf85efcea64432642d97f709741fefa833',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/欧洲史/牛津通识读本：The Enlightenment.epub': '0bebda3d36a28e507998716e8a9f161af7a7f17ed68b0e0e3070208c2bcdffda',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/哲学/哲学/哲学家/尼采/牛津通识读本：尼采.epub': '0dd7da72bfbf259d62547996ed310ad903bb9b0e645edab142b67f75203e45c1',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/哲学/哲学/哲学家/康德/牛津通识读本：康德.epub': '65ba4bdb4249576ffb0f2c51b4bf0cff19f72fd30dc07f19da4b45e745ace5bf',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/哲学/哲学/哲学家/维特根斯坦/牛津通识读本：维特根斯坦.epub': '2bd3d139c64db833dcd3a6bcf655bacd016249e1550cab3c1971ec84d9b62bc5',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/哲学/哲学/科学哲学/牛津通识读本：科学哲学 (第1版).epub': '4fcb50954f0dfe79f905e5e2476248344e009dd6ebf2dd238de0b5a3dd632128',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/哲学/哲学/逻辑学/牛津通识读本：简明逻辑学 (第1版).epub': '246d9cbf94d852c1599767d98a4ba7ea6127e0f4f3954d37032c771ce8a7de85',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/心理学/心理学/认知心理学/巴里·施瓦茨：选择的悖论——用心理学解读人的经济行为.epub': '1f9ddeb6d56e01b425624d3417130d06c7a7ef25aac2f59a8e02d6d43e7c6531',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/中国/(其它)/王小波：王小波全集.epub': '3fe51eadd1d8c52e02c8d1da0031efc44b272cd34954b98933ca954fa7390bc5',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/外交与国际关系/牛津通识读本：Diplomacy.epub': '563076f84bb61b06d90776efcaad24f31189ee19fc544c11507c8c2d0aaf6684',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/民主与宪政/塞缪尔·亨廷顿：第三波——20世纪后期民主化浪潮 (刘军宁译).epub': 'fe46b6eeb125e72c0537f80b901f9a598bd9eca12740cf0c9c60ececa495c248',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/资本主义/牛津通识读本：资本主义.epub': '458f5087a203f2ce7a281047d37c325714663923f9c3a4b33dd5d426d985f811',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/美国/政治制度/牛津通识读本：美国总统制 (第1版).epub': 'fe2b9459bfb5a09118321da083fa54305ed10574a7760a8f317219eb9d128597',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/苏联/大清洗与古拉格/阿瑟·库斯勒：Darkness at Noon.epub': '5f49432ed89d19de76edd0a5546b6442f9d2b8e4b753f4d69b7495fcafa9874a',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/经济/经济/经济学/通俗读物/牛津通识读本：大众经济学.epub': '764978c56b44551ca001304b757b410e751d5991a27d8dda5ae9688417cab4d3',
          'VoiceOfML/Teachers\x00A1 马克思&恩格斯/04-02 马克思恩格斯传记/卡尔·马克思与现代社会的诞生.epub': '74986f4fe8b275ff80e03af5970702fd3c19060c00c33e575ca0778e04bfc62b',
          'VoiceOfML/Teachers\x00A2 列宁/04-02 年谱 回忆 传记/《回忆列宁》（第二卷）（1891年至十月革命胜利）.epub': 'ce1c916f2bc116353df4ddb0beea26bdc4fbf1ceb2bb6f5041fff724b8003b79',
          "VoiceOfML/VOMEBOOK\x00马列之声ebook小组第三批成果集成赞助部分/jiang2-贡献/伊斯-兰与中东问题研究资料集成（650余种）/伊斯兰与中东问题研究资料集成（650余种）/伊斯兰国(ISIS)研究/Gwynne+Dyer-Don't+Panic_+ISIS,+Terror+and+Today's+Middle+East-Random+House+Canada+(2015)(1).epub": 'beefb934717705931cab2fb451dc3ca1843263a0162760a3138d219a65cd7d1c'},
 'mobi': {'VoiceOfML/MLMRL-Hub\x00000398/1870520043_4875_【精品汇-311】今日简史：人类命运大议题v2.0.mobi': '6f6dbc411f85174dcc869b0b55d220c802cc9014aa86b7f38015662e26ab0355',
          'VoiceOfML/MLMRL-Hub\x00000775/1870520043_8796_毛泽东选集全四卷精排 - 毛泽东.mobi': '6d541ccdb5168c27345fb5b8abe2cf12cc51f264e30d82e2faaaacc744cb8367',
          'VoiceOfML/MLMRL-Hub\x00000883/1870520043_9978_毛泽东选集第六卷_主人公网友版_毛泽东_2014_Z_Library.mobi': 'a5eb23127e879ea47ee7074067d1092ef25b021de96ce95311010661ae34380e',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/军事/军事/武器/牛津通识读本：Nuclear Weapons.mobi': 'aba0e148a7d2fe75e218a97babdb3cc30422b556f0cf0cdf53cb69adf75e6c1d',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/军事/军事/现代军事史/冷战/牛津通识读本：The Cold War.mobi': '9b45406f3b8c6ccee5e45d4ffb07bc2a78269ec04f59fd75ff4008ed65c27232',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/世界史/尤瓦尔·赫拉利：人类简史——从动物到上帝.mobi': 'febbd008782d62c23635d73d7cb8f895b88d03d6f802ddd40102b04c6206f3f4',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/世界史/贾雷德·戴蒙德：枪炮、病菌与钢铁——人类社会的命运.mobi': 'e47bb97007c80d4b0d1ca5b22df647fe3eff570652ef07e515c33d5b2e98ef03',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/古罗马/牛津通识读本：The Roman Empire.mobi': '5f061dd0dc271e5023768ea7f926d8ca69aa495929995ed98a38fb13ce99ee95',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/欧洲史/牛津通识读本：The Crusades.mobi': '0d0f1a34b3129ed2d335b705f23d528297f0fb7ede18f76f5f966fcce44dc6cb',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/历史/历史/美国/牛津通识读本：The Great Depression and The New Deal.mobi': '75d6bc518748e4ac93a9403e82a58ed143c704f054e41469b729616926498f1e',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/(其它)/埃里克·霍弗：狂热分子——码头工人哲学家的沉思录.mobi': '27734654e21d45c15f6e77870bb52fb571907164e498f949cb034fbb2f15517b',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/外交与国际关系/牛津通识读本：Geopolitics (第1版).mobi': '4231674cad6266984c06b2bcadfec7554c5a5df203857773449f92204d1fca27',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/外交与国际关系/牛津通识读本：International Relations.mobi': '4fb789b3295715969d6e25c7326bd2090b01ce5e8b5b69b85ccf458ea24d6fe0',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/民主与宪政/牛津通识读本：Democracy.mobi': '0bb779e79efc8e634f6b13dcd71fba7e523ae0daee562f6a6f13c2c8c105683c',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/政治理论/社会主义/牛津通识读本：Socialism.mobi': '0989d11dfe246a74ee96b3cd8270dc7f0f63df81e257abef95f5189b34c2711f',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/政治（含大量禁书）/政治/苏联/苏共历史/牛津通识读本：The Russian Revolution.mobi': 'b7b1431c36c3971099fda2dff625f4bc0d32bf4f99048758d1ded4992e226940',
          'VoiceOfML/MLMRL-Library\x00安全培训/维基备份/软件/综合性资料/编程随想的博客/经济/经济/经济学/教材/格里高利·曼昆：经济学原理——微观分册 (第3版 插图版).mobi': '16901f923bd11c8c87b017bf9366de56f4011a76e4613f36a2b2cad6857da30e',
          'VoiceOfML/Teachers\x00A4 毛泽东主席/04-01 毛泽东著作单行本/毛泽东诗词/毛泽东诗词全集.mobi': '13c39f70595bd58306ff40c0ae44c820649659adcf2d4f068d8d083f9a4d7593',
          'VoiceOfML/Teachers\x00A4 毛泽东主席/04-01 毛泽东著作单行本/毛泽东诗词/红色经典：智读毛泽东诗词.mobi': 'd2b77fee200fde4fab0ef8284aa614632a52f89a2bc422f39a2608b2f5117932'}}


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _load(store: HubBucketStore, bucket: str, path: str):
    raw = retry_read(lambda: store.read_bytes(bucket, path))
    return raw, json.loads(raw)


def _rewrite(raw: bytes, removed_keys: set[str], label: str) -> bytes:
    value = json.loads(raw)
    if value.get("version") != 1 or value.get("kind") != "ebook-chapter-stream-index":
        raise ValueError("unexpected ebook index contract: " + label)
    failures = value.get("failures", [])
    kept = [failure for failure in failures if failure.get("key") not in removed_keys]
    if len(kept) == len(failures):
        return raw
    updated = {**value, "failures": kept}
    return (json.dumps(updated, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _validate_canonical(extension: str, payload: dict) -> dict[str, dict]:
    target = ebook_upgrade_profile(extension)
    if target is None:
        raise ValueError("unsupported ebook extension")
    files = {entry["key"]: entry for entry in payload.get("files", [])}
    if len(files) != len(payload.get("files", [])):
        raise ValueError("duplicate file keys in canonical ebook index")
    failures = {failure["key"]: failure for failure in payload.get("failures", [])}
    if len(failures) != len(payload.get("failures", [])):
        raise ValueError("duplicate failure keys in canonical ebook index")
    verified = VERIFIED[extension]
    selected = {}
    for key, digest in verified.items():
        failure = failures.get(key)
        prior = files.get(key, {})
        if not (isinstance(failure, dict)
                and failure.get("source_extension") == extension
                and failure.get("profile") == target
                and failure.get("source_sha256") == digest
                and prior.get("source_sha256") == digest
                and ebook_profile_upgrade(extension, prior.get("profile")) == target
                and not prior.get("fallback") and not prior.get("object")):
            raise ValueError("verified failure checkpoint drifted: " + key)
        selected[key] = failure
    return selected


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", choices=("true", "false"), default="false")
    args = parser.parse_args()
    store = HubBucketStore()
    summary = {"kind": "reconcile-verified-ebook-failures", "apply": args.apply == "true", "extensions": {}}
    planned = []
    for extension in sorted(VERIFIED):
        canonical_path = f"chapters/ebook/{extension}/index.json"
        raw, payload = _load(store, BUCKET, canonical_path)
        selected = _validate_canonical(extension, payload)
        shard_count = 8
        shard_removed = 0
        shard_plans = []
        seen_shards = set()
        for shard_index in range(shard_count):
            shard_path = f"chapters/ebook/{extension}/index-{shard_index:02d}.json"
            shard_raw, shard_payload = _load(store, BUCKET, shard_path)
            if shard_payload.get("version") != 1 or shard_payload.get("kind") != "ebook-chapter-stream-index":
                raise ValueError("unexpected shard contract: " + shard_path)
            removed = set()
            for failure in shard_payload.get("failures", []):
                key = failure.get("key")
                if key in selected:
                    if (failure.get("source_sha256") != selected[key].get("source_sha256")
                            or failure.get("profile") != selected[key].get("profile")):
                        raise ValueError("shard failure identity differs: " + key)
                    if key in seen_shards:
                        raise ValueError("verified failure appears in multiple shards: " + key)
                    seen_shards.add(key)
                    removed.add(key)
            if removed:
                shard_removed += len(removed)
                shard_plans.append((shard_path, shard_raw, _rewrite(shard_raw, removed, shard_path), len(removed)))
        if seen_shards != set(selected):
            raise ValueError("verified failures do not match the eight shard indexes: " + extension)
        updated = _rewrite(raw, set(selected), canonical_path)
        summary["extensions"][extension] = {
            "canonical_path": canonical_path,
            "before_failures": len(payload.get("failures", [])),
            "removed_failures": len(selected),
            "after_failures": len(json.loads(updated).get("failures", [])),
            "shard_removed": shard_removed,
            "before_sha256": _digest(raw),
            "after_sha256": _digest(updated),
        }
        planned.append((extension, canonical_path, raw, updated, shard_plans))
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    if args.apply != "true":
        return 0
    for extension, canonical_path, before_raw, updated, shard_plans in planned:
        for shard_path, shard_raw, shard_updated, _count in shard_plans:
            current, _ = _load(store, BUCKET, shard_path)
            if _digest(current) != _digest(shard_raw):
                raise ValueError("shard index changed before repair write: " + shard_path)
            store.put_bytes(BUCKET, shard_path, shard_updated)
            readback_raw, readback = _load(store, BUCKET, shard_path)
            if _digest(readback_raw) != _digest(shard_updated) or readback != json.loads(shard_updated):
                raise ValueError("shard repair readback differs: " + shard_path)
        current, _ = _load(store, BUCKET, canonical_path)
        if _digest(current) != _digest(before_raw):
            raise ValueError("canonical index changed before repair write: " + canonical_path)
        store.put_bytes(BUCKET, canonical_path, updated)
        readback_raw, readback = _load(store, BUCKET, canonical_path)
        if _digest(readback_raw) != _digest(updated) or readback != json.loads(updated):
            raise ValueError("canonical repair readback differs: " + canonical_path)
    summary["verified"] = True
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
