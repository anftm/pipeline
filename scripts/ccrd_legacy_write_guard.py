"""Interim cutover guard for the index-only CW:0 writer, not a writer fence."""
from __future__ import annotations

try:
    from . import ccrd_index_contract as contract
except ImportError:
    import ccrd_index_contract as contract


def require_index_only_space(token: str | None, *, expected_revision: str | None = None) -> str:
    from huggingface_hub.utils import get_session

    client = get_session()
    revision = contract.require_legacy_space(client, token)
    if expected_revision is not None and revision != expected_revision:
        raise RuntimeError('CCRD Space main differs from the pinned index-only revision; refusing legacy publication')
    contract.require_legacy_space_unchanged(client, token, revision)
    return revision


class _Guarded:
    """Expose only the methods used by the index-only publication flow."""

    def __init__(self, target, check, *, reads, writes):
        self._target, self._check = target, check
        self._reads, self._writes = reads, writes

    def __getattr__(self, name):
        if name in self._reads:
            return getattr(self._target, name)
        if name not in self._writes:
            raise AttributeError(name)

        def write(*args, **kwargs):
            self._check()
            return getattr(self._target, name)(*args, **kwargs)
        return write


class _GuardedSpace(_Guarded):
    def __init__(self, api, revision, check):
        super().__init__(api, check, reads=('get_space_runtime', 'get_space_variables'), writes=())
        self._revision = revision
        self._commit_dispatched = False

    def space_info(self, *args, **kwargs):
        info = self._target.space_info(*args, **kwargs)
        # The coordinator's post-commit readback expects the new child. All
        # prewrite evidence must instead agree with the authenticated parent.
        if not self._commit_dispatched and getattr(info, 'sha', None) != self._revision:
            raise RuntimeError('CCRD Space observation differs from the pinned index-only revision')
        return info

    def create_commit(self, *, repo_id, repo_type, parent_commit, commit_message, operations):
        if self._commit_dispatched or (repo_id, repo_type, parent_commit) != (contract.SPACE, 'space', self._revision):
            raise ValueError('CCRD legacy commit must be a single attempt on the pinned Space parent')
        self._check()
        self._commit_dispatched = True
        return self._target.create_commit(repo_id=repo_id, repo_type=repo_type, revision='main',
                                          parent_commit=parent_commit, commit_message=commit_message, operations=operations)


class PublicationWriters:
    """Pin live main for one action and recheck at each actual mutation.

    Claims, evidence and journal head CAS are writes too. Keep all original
    CAS/readbacks, including after uncertain outcomes; none fence Space main.
    """

    def __init__(self, journal, pointer_store, api):
        if getattr(api, 'endpoint', None) != contract.HUB:
            raise ValueError('CCRD legacy publication requires the canonical Hub endpoint')
        self._token = getattr(api, 'token', None)
        self.revision = require_index_only_space(self._token)
        self._refusal = None
        self.journal = _Guarded(journal, self._check, reads=('read_head', 'read_intent', 'read_record', 'read_evidence'),
                               writes=('put_head', 'put_intent', 'put_record', 'put_evidence'))
        self.pointer_store = _Guarded(pointer_store, self._check, reads=('read_for_update',), writes=('compare_and_swap',))
        self.api = _GuardedSpace(api, self.revision, self._check)

    def raise_if_refused(self):
        # A lower-level uncertain-write readback can see the intended bytes
        # from a different writer. It must not turn our refusal into success.
        if self._refusal is not None:
            raise self._refusal

    def _check(self):
        self.raise_if_refused()
        try:
            require_index_only_space(self._token, expected_revision=self.revision)
        except Exception as error:
            self._refusal = error
            raise
