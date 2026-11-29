"""Fixed wire identities for the reviewed 1fadd6fe CHM addition, not authorization."""
from . import reader_image_history_publish as legacy, search_publication_pointer as search

B = legacy.ASSETS
INDEX = 'chapters/ebook/chm/index.json'
KEY = '1fadd6fe85a1865d342216ef9dddf05776d0862b0e875ad4526c6aaa9a558d05'
NOW = '2026-11-29T02:05:00+00:00'  # Reviewed serialization, not evidence of publication time.
GEN = '1b0743c9d3441cdf880567f39c3853514bb89f6e99ef686855269066bb78e69c'
NEXT_GEN = '9069dec88f0f5d7b8d5c998d040b572fad8295ef021eb6782f11c3f18bab076c'
NEXT_POINTER = '5028d11909733357c2e95c1dd5c0c48adb2a8acbad1241b290d9b430bf99f6d5'
SEARCH_GEN = 'b1412a7e35aa98f01424105b8251de6e8320e85e5f96ece111f82e9d8749b343'
SEARCH_REV = 'b3545b1cf5cf4a686e852d562d6bb8cd203bd454'
SEARCH_MANIFEST = f'generations/{SEARCH_GEN}/manifest.json'
READING = f'reader-index/v3/generations/{GEN}/catalog.json'
PARENT = legacy.Version('1092fde2ae0544bfaa233e6e7cb02a43ab1242b3c9e6bc7b9ee49d7a13bc4137', 419325644,
                        '"45bef82861f5f127fe3d1a717738dfe0c0503d64d6749bbc5538a28ef195fb76"')
CAT_TARGET = ('303ef484172599d39f76aa2696c4361bfac250dafa1713b65ae527dc857c970a', 424153450)
SIDE_TARGET = ('f299f44e7eab7669e9f22b6e0fafa969a46d1731e701534392983791c5fccd8e', 2154530)
SNAPSHOT = 'reader-index/generations/66b889327486ec2d272c6d469b23de02/reader_assets.json.gz'
BEFORE = legacy.Version('78285298e0b21fd21476981c894f2e5d40921126888876f398ed73ac1321844a', 2154504,
                        '"9cc9a9fb79f4670d25518dae4b9d53c45c1cc5ed1de5765dcd8a329e23c806cd"')
BASE = f'reader-index/snapshots/{BEFORE.sha256}/reader_assets.json.gz'
POINTER = legacy.Version('27ee4bb1a1b2059aa3eef46a90f680bdcd75ee3bcc37953aa70de48fbd6a2986', 667,
                         '"93850299fbf59920cd4b16001e238dbd5cff3f0fd3a02bec4bbf84ea2766a6af"')
FIXED = {
    (B, BASE): BEFORE,
    (B, READING): legacy.Version('11f2ecd82140770933acb098f84ef3b5a3e1bfcf2874534503dc6804f414ae0a', 505,
                                 '"d3e13fd6f9343ba8f5a8bd513871fc5973c8a0b70c2088e180c7b32d62f2cac6"'),
    (B, INDEX): legacy.Version('85489a6dc5e6330c3dbef096807f954e04da1e4ea2cca8a81c2009e009295249', 1211769,
                               '"9ffdf06516314752bc0b98eac31c2ed2aeb1487cd5629120929ffe92fab92989"'),
    (search.BUCKET, search.KEY): legacy.Version('b34c5c03fa6dc392b00f13089fb74fc354d3c58bb48679cd29814bf17e107a1b', 253,
                                                 '"bf5aa7a636636a7ca2fc0382340e26f32c7482f4cf0634029b505284c82fdae2"'),
    (search.BUCKET, SEARCH_MANIFEST): legacy.Version('8e1b6dd9290b2620bdf2ab8c4cb0574402b1764dd6df0139dc44994d80db3e42', 23625,
                                                     '"23accd94fb8ffe869b09b0ade369499cf473e9eb89247944ab4427ef1a8fba38"'),
}
# All six still-absent rows of this exact index. No processing record may be released.
PROCESSING = {f'reader-index/processing/stream-upload-{suffix}.json': digest for suffix, digest in (
    ('7f3534f69ca4597727a8a83b7fa8b0f9', 'f604410c70578008b8a11adba4ec6351a4b773d581ae70bed9e4e48a283a9532'),
    ('5b211d6df9b2e387b7b59327c4adca20', 'd87eda14ea4cc7f24f07ff466a6b632f065127a736ff0551da25107a91c8132d'),
    ('48b9993e924e6c4939e952710be9a841', '79b0a6f089afaf306be8db6c99f76e7846f6e1a915dc9da8a758f1ed884b0c13'),
    ('0a249123011f11e034b27cfe11069618', 'ce02b7edd650133ed66eb8ba14bc9828f649ceda115572c0dd76f111dd6a123b'),
    ('6a59fbd6080a0452104328ddc5315100', 'ba994246390013710f9f6afa8e30d73e6d898086970a78e8dad74ec26d3e5acf'),
    ('a72d7c3357fd58f3f40189519c998a29', '6d1c706d813366e2da575b551698e6b58ef07bc638f5a3d785070238396e9943'),
)}
MANIFEST_SHA = 'f0394a713902365be0066f6733464d4fe2c50aff963aa52bf9cd6fdc241d5d83'
