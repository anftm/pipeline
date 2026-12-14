"""Synthetic snapshots through the real pin, raw corpus and staging verifiers."""
from dataclasses import replace
import json
import unittest
from unittest.mock import patch

from scripts import ccrd_lifecycle as lifecycle
from scripts import ccrd_raw_binding as binding
from scripts import ccrd_raw_release as release
from scripts import ccrd_raw_staging_pin as pin
from tests import test_ccrd_raw_staging_pin as pinned
from tests.test_ccrd_raw_release import fixture, real_planner

canonical, digest, identity = lifecycle.canonical, lifecycle.digest, pinned.ident


def pin_ref(raw):
    return {'path': f'{pin.PIN_PREFIX}{digest(raw)}.json', **identity(raw)}


def alternate_pin(raw):
    """Same raw activation, index and candidate identity; different exact pin."""
    value = json.loads(raw)
    desc = json.loads(bytes.fromhex(value['description_hex']))
    desc['non_target_database_audit']['seconds'] += 1
    desc_raw = canonical(desc)
    return canonical({**value, 'description_hex': desc_raw.hex(), 'description_sha256': digest(desc_raw)})


class BindingTests(unittest.TestCase):
    def setUp(self):
        self.planner = self.enterContext(real_planner())
        self.base = '原有 CW:0\n'.encode()
        self.new = '更新 CW:0\n'.encode()
        members = {pin.CW0: self.base, 'CCRD/other.txt': b'preserved raw text'}
        manifest, archive = fixture(members)
        metadata = b'fixture independently approved base metadata'
        self.enterContext(patch.object(release, 'BASE_COUNT', len(members)))
        self.enterContext(patch.object(release, 'BASE_METADATA', (len(metadata), digest(metadata))))
        self.raw_objects = {'archive': archive, 'manifest': manifest, 'base_metadata': metadata,
                            'trusted_manifest_sha256': digest(manifest)}
        self.anchor = {'trusted_base_manifest_sha256': digest(manifest), 'base_cw0': identity(self.base)}
        _, parent = pinned.index(self.base, self.planner)
        self.objects = {}
        for ref in [*parent['databases'].values(), *parent['metadata'], *parent['archives']]:
            obj = ref['path'].encode()
            self.objects[ref['path']] = obj
            ref.update(identity(obj))
        parent['base_metadata_sha256'] = next(ref['sha256'] for ref in parent['metadata']
                                              if ref['path'].endswith('/data/search_data.json.gz'))
        self.parent_manifest = canonical(parent)
        self.parent_index = canonical(pinned.activation(parent, digest(self.parent_manifest)))
        self.parent_raw = release.make_release(index_activation=self.parent_index,
                                               index_manifest=self.parent_manifest, **self.raw_objects)
        self.parent_pin = self.bootstrap_pin(self.parent_raw)
        self.value, self.approved, self.observed = self.step(self.parent_manifest, self.parent_raw, self.parent_pin,
                                                              self.base, self.new, 'a' * 40)
        self.raw = canonical(self.value)

    def bootstrap_pin(self, raw_activation):
        key, raw = pin.make_bootstrap(incumbent_index_activation=self.parent_index,
                                      incumbent_index_manifest=self.parent_manifest,
                                      bootstrap_raw_activation=raw_activation,
                                      trusted_index_activation_sha256=digest(self.parent_index),
                                      trusted_index_manifest_sha256=digest(self.parent_manifest),
                                      approved_bootstrap_activation_sha256=digest(raw_activation), **self.anchor)
        self.assertEqual(key, pin_ref(raw)['path'])
        return raw

    def step(self, parent_m, parent_raw, parent_pin, old, new, rev, parent_overlay=None):
        parent = json.loads(parent_m)
        desc = pinned.description(parent_m, parent, old, new, self.planner)
        for item in desc['metadata'].values():
            data = self.objects[item['parent_path']] if item['source'] == 'parent' else b'new metadata ' + new
            item.update(identity(data))
        desc['cw_database'].update(identity(b'new CW database ' + new))
        normalized = {**desc, 'non_target_database_audit': {k: v for k, v in desc['non_target_database_audit'].items()
                                                           if k != 'seconds'}}
        del normalized['candidate_identity']
        desc['candidate_identity'] = digest(canonical(normalized))
        approved = canonical(desc)
        plan = self.planner.make(parent_m, desc)
        child_m = canonical(plan['manifest'])
        child_index = canonical(pinned.activation(plan['manifest'], digest(child_m)))
        child_overlay = None if new == self.base else new
        child_raw = release.make_release(index_activation=child_index, index_manifest=child_m,
                                         overlay=child_overlay, **self.raw_objects)
        child_key, child_pin = pin.make(parent_raw_activation=parent_raw, candidate_raw_activation=child_raw,
                                       parent_index_pointer=parent_m, approved_description=approved,
                                       parent_activation_sha256=digest(parent_raw), parent_pointer_sha256=digest(parent_m),
                                       approved_child_activation_sha256=digest(child_raw),
                                       approved_description_sha256=digest(approved), **self.anchor)
        refs = [*lifecycle.references(parent, 'current.json'), *lifecycle.references(plan['manifest'], 'current.json')]
        for entry in plan['objects']:
            if entry['source'] == 'parent':
                data = self.objects[entry['source_path']]
            else:
                data = (b'new CW database ' if entry['kind'] == 'CW database' else b'new metadata ') + new
            self.objects[entry['target']] = data
        observed = binding.Observation(
            parent_space_revision=rev, parent_pin=parent_pin, child_pin=child_pin,
            parent_raw_activation=parent_raw, child_raw_activation=child_raw,
            parent_index_activation=canonical(json.loads(parent_raw)['index_activation']), child_index_activation=child_index,
            parent_index_manifest=parent_m, child_index_manifest=child_m,
            base_archive=self.raw_objects['archive'], base_manifest=self.raw_objects['manifest'],
            base_metadata=self.raw_objects['base_metadata'], parent_overlay=parent_overlay, child_overlay=child_overlay,
            index_members={ref['path']: identity(self.objects[ref['path']]) for ref in refs})
        self.assertEqual(child_key, pin_ref(child_pin)['path'])
        value = {'version': 1, 'kind': binding.KIND, 'parent_space_revision': rev,
                 'parent_pin': pin_ref(parent_pin), 'child_pin': pin_ref(child_pin),
                 'parent_raw_activation_sha256': digest(parent_raw), 'child_raw_activation_sha256': digest(child_raw)}
        return value, approved, observed

    def verify(self, raw=None, **changes):
        return binding.verify(self.raw if raw is None else raw, **{
            'approved_binding_sha256': digest(self.raw), 'approved_description': self.approved,
            'approved_description_sha256': digest(self.approved), 'observed': self.observed, **self.anchor, **changes})

    def test_strict_bounded_canonical_field(self):
        self.assertEqual(binding.decode(self.raw), self.value)
        for raw in (self.raw + b' ', b'\xef\xbb\xbf' + self.raw, b'\xff', b'[]', bytearray(self.raw),
                    self.raw.replace(b'"version":1', b'"version":1,"version":1'),
                    b' ' * (binding.MAX_BINDING + 1)):
            with self.subTest(prefix=raw[:24]), self.assertRaises(ValueError):
                binding.decode(raw)
        for key, value in [('version', True), ('version', 1.0), ('version', 2), ('extra', 1),
                           ('parent_space_revision', 'A' * 40), ('parent_space_revision', 'a' * 39),
                           ('parent_raw_activation_sha256', 'a' * 64 + '\n'), ('child_pin', self.value['parent_pin'])]:
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                binding.decode(canonical({**self.value, key: value}))
        for field, value in [('bytes', True), ('bytes', 1.0), ('bytes', 0), ('bytes', pin.MAX_PIN + 1),
                             ('path', '../pin.json'), ('path', 'generations/ccrd-four-' + 'a' * 64 + '/manifest.json'),
                             ('sha256', 'A' * 64), ('bucket', pin.BUCKET)]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                binding.decode(canonical({**self.value, 'child_pin': {**self.value['child_pin'], field: value}}))

    def test_bootstrap_and_prior_successor_pins_both_link(self):
        with patch.object(release, 'verify_successor', wraps=release.verify_successor) as verify:
            parent, child = self.verify()
        verify.assert_called_once()
        self.assertEqual((parent.release_sha256, child.release_sha256),
                         (self.value['parent_raw_activation_sha256'], self.value['child_raw_activation_sha256']))
        self.assertEqual(child.index_manifest_sha256, digest(self.observed.child_index_manifest))
        self.assertEqual((parent.overlay_present, child.overlay_present), (False, True))
        value, description, observed = self.step(self.observed.child_index_manifest, self.observed.child_raw_activation,
                                                 self.observed.child_pin, self.new, self.base, 'b' * 40, self.new)
        raw = canonical(value)
        previous, following = self.verify(raw, approved_binding_sha256=digest(raw), observed=observed,
                                          approved_description=description, approved_description_sha256=digest(description))
        self.assertEqual(previous, child)
        self.assertFalse(following.overlay_present)
        self.assertEqual(following.cw0_sha256, digest(self.base))
        with self.assertRaisesRegex(ValueError, 'parent pin'):
            self.verify(raw, approved_binding_sha256=digest(raw), approved_description=description,
                        approved_description_sha256=digest(description),
                        observed=replace(observed, parent_pin=alternate_pin(observed.parent_pin)))

    def test_same_index_substituted_pin_and_exact_description_bytes(self):
        alt_pin = alternate_pin(self.observed.child_pin)
        approved_child = self.value['child_raw_activation_sha256']
        alt = pin.decode(alt_pin, path=pin_ref(alt_pin)['path'], approved_child_activation_sha256=approved_child)
        self.assertEqual(alt['candidate_identity'], json.loads(self.approved)['candidate_identity'])
        self.assertEqual(alt['description_sha256'], digest(bytes.fromhex(alt['description_hex'])))
        with self.assertRaisesRegex(ValueError, 'child pin'):
            self.verify(observed=replace(self.observed, child_pin=alt_pin))
        readdressed = canonical({**self.value, 'child_pin': pin_ref(alt_pin)})
        with self.assertRaisesRegex(ValueError, 'raw binding'):
            self.verify(readdressed, observed=replace(self.observed, child_pin=alt_pin))
        with self.assertRaisesRegex(ValueError, 'exact approved description'):
            self.verify(readdressed, approved_binding_sha256=digest(readdressed),
                        observed=replace(self.observed, child_pin=alt_pin))

    def test_parent_same_index_and_effective_text_cannot_be_relinked(self):
        # Explicit parent overlay and null parent are both valid, but not the
        # same raw activation. Reapprove the alternative and change its pin.
        explicit = release.make_release(index_activation=self.parent_index, index_manifest=self.parent_manifest,
                                        overlay=self.base, **self.raw_objects)
        explicit_pin = self.bootstrap_pin(explicit)
        raw = canonical({**self.value, 'parent_pin': pin_ref(explicit_pin),
                         'parent_raw_activation_sha256': digest(explicit)})
        observed = replace(self.observed, parent_pin=explicit_pin, parent_raw_activation=explicit, parent_overlay=self.base)
        with self.assertRaisesRegex(ValueError, 'raw binding'):
            self.verify(raw, observed=observed)
        with self.assertRaisesRegex(ValueError, 'exact live parent'):
            self.verify(raw, approved_binding_sha256=digest(raw), observed=observed)

    def test_live_snapshots_and_approval_anchors_are_not_filled_from_artifact(self):
        for field, value in [('parent_space_revision', 'b' * 40), ('parent_pin', None), ('child_pin', None),
                             ('parent_raw_activation', self.parent_raw + b' '),
                             ('child_raw_activation', self.observed.child_raw_activation + b' '),
                             ('parent_index_activation', self.parent_index + b' '),
                             ('child_index_activation', self.observed.child_index_activation + b' '),
                             ('parent_index_manifest', self.parent_manifest + b' '),
                             ('child_index_manifest', self.observed.child_index_manifest + b' '),
                             ('base_archive', self.observed.base_archive[:-1]), ('base_manifest', b'mismatch'),
                             ('base_metadata', b'mismatch'), ('parent_overlay', self.base), ('child_overlay', None)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.verify(observed=replace(self.observed, **{field: value}))
        for field, value in [('approved_binding_sha256', '0' * 64), ('approved_description_sha256', '0' * 64),
                             ('approved_description', self.approved + b' '), ('trusted_base_manifest_sha256', '0' * 64),
                             ('base_cw0', identity(b'wrong base'))]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.verify(**{field: value})
        raw = canonical({**self.value, 'parent_pin': {**self.value['parent_pin'], 'bytes': len(self.parent_pin) + 1}})
        with self.assertRaisesRegex(ValueError, 'pin byte count'):
            self.verify(raw, approved_binding_sha256=digest(raw))

    def test_base_cw0_must_match_reviewed_manifest_even_with_two_overlays(self):
        explicit = release.make_release(index_activation=self.parent_index, index_manifest=self.parent_manifest,
                                        overlay=self.base, **self.raw_objects)
        value, description, observed = self.step(self.parent_manifest, explicit, self.bootstrap_pin(explicit),
                                                 self.base, self.new, 'a' * 40, self.base)
        false_base = identity(b'not the base CW:0')
        parent_pin, child_pin = (canonical({**json.loads(raw), 'base_cw0': false_base})
                                 for raw in (observed.parent_pin, observed.child_pin))
        raw = canonical({**value, 'parent_pin': pin_ref(parent_pin), 'child_pin': pin_ref(child_pin)})
        with self.assertRaisesRegex(ValueError, 'approved base CW:0 differs from the verified manifest'):
            self.verify(raw, approved_binding_sha256=digest(raw), base_cw0=false_base,
                        approved_description=description, approved_description_sha256=digest(description),
                        observed=replace(observed, parent_pin=parent_pin, child_pin=child_pin))

    def test_reapproved_raw_activation_does_not_approve_a_changed_preserved_index(self):
        manifest = json.loads(self.observed.child_index_manifest)
        manifest['databases']['CCRD'].update(identity(b'different preserved database'))
        changed = canonical(manifest)
        index = canonical(pinned.activation(manifest, digest(changed)))
        # A coherent standalone raw snapshot does not authorize the new index.
        activation = release.make_release(index_activation=index, index_manifest=changed,
                                          overlay=self.new, **self.raw_objects)
        child_pin = canonical({**json.loads(self.observed.child_pin), 'candidate_raw_activation': json.loads(activation),
                               'candidate_activation_sha256': digest(activation)})
        raw = canonical({**self.value, 'child_pin': pin_ref(child_pin), 'child_raw_activation_sha256': digest(activation)})
        with self.assertRaisesRegex(ValueError, 'reproduced staging plan'):
            self.verify(raw, approved_binding_sha256=digest(raw), observed=replace(self.observed, child_pin=child_pin,
                        child_raw_activation=activation, child_index_activation=index, child_index_manifest=changed))

    def test_drift_and_absence_of_live_unchanged_members_fail(self):
        parent = json.loads(self.parent_manifest)
        child = json.loads(self.observed.child_index_manifest)
        for path in (parent['databases']['RMRB']['path'], parent['archives'][0]['path'], child['archives'][0]['path'],
                     next(ref['path'] for ref in child['metadata'] if ref['path'].endswith('/data/search_data.json.gz'))):
            data = self.objects[path]
            changed = bytes([data[0] ^ 1]) + data[1:]
            observed = replace(self.observed, index_members={**self.observed.index_members, path: identity(changed)})
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, 'live index member differs'):
                self.verify(observed=observed)
        observed = replace(self.observed, index_members={})
        with self.assertRaisesRegex(ValueError, 'live index member inventory'):
            self.verify(observed=observed)


if __name__ == '__main__':
    unittest.main()
