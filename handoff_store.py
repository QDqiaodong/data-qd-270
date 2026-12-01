"""Three-volume offline handoff of a ``catalog-v1`` export byte stream.

``seal_handoff`` splits one export file into three independent volumes so that
any two of them reconstruct the original bytes, ``open_handoff`` opens a
stream from those volumes while tolerating one missing or corrupted volume,
and ``repair_handoff`` rebuilds one faulty volume from the other two.

The representation is deliberately simple and streaming-only.  For an original
stream of ``B`` bytes (``B >= 1``), pair up consecutive bytes ``(s[2i], s[2i+1])``:

* volume 0 holds every even-indexed byte,
* volume 1 holds every odd-indexed byte (the final slot is zero padding when
  ``B`` is odd),
* volume 2 holds the XOR of volumes 0 and 1.

All three volumes therefore hold ``ceil(B / 2)`` bytes.  Any two volumes
reconstruct the pair (``a``, ``b`` or ``a xor b``), and the reader interleaves
them, dropping the padding slot.  The manifest is a small ASCII-JSON document
carrying the seal identity, the original length and digest, and the length and
digest of every volume.  Nothing is ever buffered beyond bounded chunks, so
peak memory does not scale with the handoff size.
"""

import hashlib
import json
import os
import stat
import tempfile

VOLUME_NAME = 'catalog.handoff'
MANIFEST_FORMAT = 'catalog-handoff-v1'

MAX_HANDOFF_BYTES = 384 * 1024 * 1024
MAX_READ_BYTES = 128 * 1024
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_EXPORT_ID_BYTES = 128
MAX_REVISION = 2 ** 63 - 1

_READ_CHUNK = 64 * 1024          # source.read request; within 1..128 KiB
_PAIR_CHUNK = 32 * 1024          # pairs per reader fill (64 KiB of output)
_IO_CHUNK = 32 * 1024            # hashing / repair / volume read block
_HEADER_LIMIT = 90 * 1024        # bound on the catalog-v1 header line
_VOLUME_COUNT = 3


class HandoffDigestMismatch(Exception):
    """Raised when the sealed source bytes do not match the supplied digest."""


class HandoffUnavailable(Exception):
    """Raised when two or more volumes are faulty and no stream can be opened."""

    def __init__(self, bad_volumes):
        self.bad_volumes = tuple(sorted(bad_volumes))
        super().__init__(
            'handoff unavailable; faulty volumes: %r' % (self.bad_volumes,)
        )


# -- validation helpers ---------------------------------------------------


def _valid_sha256(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in '0123456789abcdef' for char in value)
    )


def _validate_identity(export_id, source_revision, sha256):
    if (
        not isinstance(export_id, str)
        or not 1 <= len(export_id.encode('utf-8')) <= MAX_EXPORT_ID_BYTES
    ):
        raise ValueError(
            'export_id must be a string of 1..%d UTF-8 bytes'
            % MAX_EXPORT_ID_BYTES
        )
    if (
        type(source_revision) is not int
        or source_revision < 0
        or source_revision > MAX_REVISION
    ):
        raise ValueError('source_revision must be an integer in [0, 2^63-1]')
    if not _valid_sha256(sha256):
        raise ValueError('sha256 must be 64 lowercase hex characters')


def _volume_paths(volume_dirs, *, must_exist):
    if isinstance(volume_dirs, (str, bytes)):
        raise ValueError('volume_dirs must be exactly three directory paths')
    try:
        items = list(volume_dirs)
    except TypeError:
        raise ValueError('volume_dirs must be exactly three directory paths')
    if len(items) != _VOLUME_COUNT:
        raise ValueError('volume_dirs must contain exactly three entries')
    paths = []
    for item in items:
        try:
            path = os.fspath(item)
        except TypeError:
            raise ValueError('volume paths must be strings or path objects')
        if not isinstance(path, str) or not path:
            raise ValueError('volume paths must be nonempty strings')
        paths.append(path)
    if len(set(paths)) != _VOLUME_COUNT:
        raise ValueError('volume_dirs must name three distinct directories')
    if must_exist:
        for path in paths:
            if not os.path.isdir(path):
                raise ValueError('volume directory does not exist: %r' % path)
    return tuple(paths)


def _pair_length(length):
    return (length + 1) // 2


def _volume_bound(length):
    return 3 * length // 4 + 128 * 1024


def _encode_manifest(export_id, source_revision, sha256, length, volume_digests):
    document = {
        'format': MANIFEST_FORMAT,
        'export_id': export_id,
        'source_revision': source_revision,
        'sha256': sha256,
        'length': length,
        'volumes': [
            {'length': _pair_length(length), 'sha256': digest}
            for digest in volume_digests
        ],
    }
    return json.dumps(
        document, ensure_ascii=True, separators=(',', ':'), sort_keys=True
    ).encode('ascii')


def _load_manifest(manifest, sha256):
    if isinstance(manifest, bytearray):
        manifest = bytes(manifest)
    if not isinstance(manifest, bytes):
        raise ValueError('manifest must be bytes')
    if len(manifest) > MAX_MANIFEST_BYTES:
        raise ValueError('manifest exceeds %d bytes' % MAX_MANIFEST_BYTES)
    try:
        document = json.loads(manifest.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        raise ValueError('manifest is not valid ASCII-JSON')
    if not isinstance(document, dict) or set(document) != {
        'format', 'export_id', 'source_revision', 'sha256', 'length', 'volumes'
    }:
        raise ValueError('manifest has an unexpected structure')
    if document['format'] != MANIFEST_FORMAT:
        raise ValueError('manifest format is not %r' % MANIFEST_FORMAT)

    export_id = document['export_id']
    revision = document['source_revision']
    manifest_sha = document['sha256']
    _validate_identity(export_id, revision, manifest_sha)
    if not _valid_sha256(sha256):
        raise ValueError('sha256 must be 64 lowercase hex characters')
    if manifest_sha != sha256:
        raise ValueError('manifest digest does not match the supplied digest')

    length = document['length']
    if type(length) is not int or not 1 <= length <= MAX_HANDOFF_BYTES:
        raise ValueError(
            'manifest length must be an integer in [1, %d]'
            % MAX_HANDOFF_BYTES
        )
    volumes = document['volumes']
    if not isinstance(volumes, list) or len(volumes) != _VOLUME_COUNT:
        raise ValueError('manifest must describe exactly three volumes')
    pair_length = _pair_length(length)
    for index, volume in enumerate(volumes):
        if not isinstance(volume, dict) or set(volume) != {'length', 'sha256'}:
            raise ValueError('manifest volume %d is malformed' % index)
        volume_length = volume['length']
        if type(volume_length) is not int or volume_length != pair_length:
            raise ValueError(
                'manifest volume %d length is inconsistent' % index
            )
        if not _valid_sha256(volume['sha256']):
            raise ValueError(
                'manifest volume %d digest is malformed' % index
            )
        if volume_length > _volume_bound(length):
            raise ValueError('manifest volume %d exceeds the size bound' % index)
    if _VOLUME_COUNT * pair_length > 2 * length + 384 * 1024:
        raise ValueError('manifest volumes exceed the total size bound')

    return {
        'export_id': export_id,
        'source_revision': revision,
        'sha256': manifest_sha,
        'length': length,
        'volumes': [dict(volume) for volume in volumes],
    }


def _check_header(line, export_id, source_revision):
    if not line.isascii():
        raise ValueError('catalog-v1 header must be ASCII JSON')
    try:
        parsed = json.loads(line)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise ValueError('invalid catalog-v1 header: %s' % error)
    if (
        not isinstance(parsed, list)
        or len(parsed) != 3
        or parsed[0] != 'catalog-v1'
        or not isinstance(parsed[1], str)
        or type(parsed[2]) is not int
    ):
        raise ValueError('invalid catalog-v1 header')
    if parsed[1] != export_id or parsed[2] != source_revision:
        raise ValueError('header identity does not match the seal identity')


def _xor_bytes(left, right):
    if len(left) != len(right):
        raise ValueError('internal error: XOR operands differ in length')
    if not left:
        return b''
    return (
        int.from_bytes(left, 'big') ^ int.from_bytes(right, 'big')
    ).to_bytes(len(left), 'big')


def _unlink(path):
    try:
        os.unlink(path)
    except OSError:
        pass


# -- sealing --------------------------------------------------------------


def seal_handoff(volume_dirs, source, *, export_id, source_revision, sha256):
    """Split ``source`` into three volumes and return the manifest bytes.

    ``source`` is a one-pass object with ``read(n)``.  The returned manifest
    must be stored separately from the volumes; it is the only description of
    how to identify and reconstruct them.
    """
    paths = _volume_paths(volume_dirs, must_exist=True)
    _validate_identity(export_id, source_revision, sha256)
    read = getattr(source, 'read', None)
    if not callable(read):
        raise ValueError('source must provide a read(n) method')

    streams = []
    temporary = []
    placed = []
    try:
        for directory in paths:
            handle, path = tempfile.mkstemp(
                prefix='.handoff-', suffix='.tmp', dir=directory
            )
            temporary.append(path)
            streams.append(os.fdopen(handle, 'wb'))

        hashers = [hashlib.sha256() for _ in range(_VOLUME_COUNT)]
        written = 0
        total_hasher = hashlib.sha256()
        carry = None
        header_buffer = bytearray()
        header_checked = False
        total = 0

        def emit(even, odd):
            nonlocal written
            parity = _xor_bytes(even, odd)
            streams[0].write(even)
            streams[1].write(odd)
            streams[2].write(parity)
            hashers[0].update(even)
            hashers[1].update(odd)
            hashers[2].update(parity)
            written += len(even)

        while True:
            chunk = read(_READ_CHUNK)
            if not isinstance(chunk, bytes):
                raise ValueError('source.read must return bytes')
            if len(chunk) > _READ_CHUNK:
                raise ValueError('source returned more bytes than requested')
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_HANDOFF_BYTES:
                raise ValueError(
                    'handoff stream exceeds %d bytes' % MAX_HANDOFF_BYTES
                )
            total_hasher.update(chunk)

            if not header_checked:
                header_buffer.extend(chunk)
                newline = header_buffer.find(b'\n')
                if newline < 0:
                    if len(header_buffer) > _HEADER_LIMIT:
                        raise ValueError('catalog-v1 header line is too long')
                else:
                    if newline > _HEADER_LIMIT:
                        raise ValueError('catalog-v1 header line is too long')
                    _check_header(
                        bytes(header_buffer[:newline]),
                        export_id,
                        source_revision,
                    )
                    header_checked = True
                    header_buffer = bytearray()

            body = chunk
            if carry is not None:
                emit(bytes((carry,)), body[:1])
                carry = None
                body = body[1:]
            if len(body) % 2:
                carry = body[-1]
                body = body[:-1]
            if body:
                emit(body[0::2], body[1::2])

        if not header_checked:
            raise ValueError('stream ended before the catalog-v1 header')
        if carry is not None:
            emit(bytes((carry,)), b'\x00')

        digest = total_hasher.hexdigest()
        if digest != sha256:
            raise HandoffDigestMismatch(
                'sealed bytes do not match the supplied SHA-256'
            )

        manifest = _encode_manifest(
            export_id,
            source_revision,
            sha256,
            total,
            [hasher.hexdigest() for hasher in hashers],
        )
        if len(manifest) > MAX_MANIFEST_BYTES:
            raise ValueError('manifest exceeds %d bytes' % MAX_MANIFEST_BYTES)
        if written != _pair_length(total):  # internal invariant
            raise ValueError('internal error: volume length drifted')

        for stream in streams:
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
        streams = []

        for index, directory in enumerate(paths):
            destination = os.path.join(directory, VOLUME_NAME)
            os.replace(temporary[index], destination)
            placed.append(destination)
        temporary = []
        return manifest
    except BaseException:
        for stream in streams:
            try:
                stream.close()
            except Exception:
                pass
        for path in temporary:
            _unlink(path)
        for path in placed:
            _unlink(path)
        raise


# -- volume identification ------------------------------------------------


def _volume_faults(paths, manifest):
    faults = []
    for index, directory in enumerate(paths):
        path = os.path.join(directory, VOLUME_NAME)
        expected_length = manifest['volumes'][index]['length']
        expected_digest = manifest['volumes'][index]['sha256']
        try:
            info = os.stat(path)
            if not stat.S_ISREG(info.st_mode) or info.st_size != expected_length:
                faults.append(index)
                continue
            hasher = hashlib.sha256()
            with open(path, 'rb') as stream:
                while True:
                    chunk = stream.read(_IO_CHUNK)
                    if not chunk:
                        break
                    hasher.update(chunk)
            if hasher.hexdigest() != expected_digest:
                faults.append(index)
        except OSError:
            faults.append(index)
    return faults


def _read_exact(stream, size):
    parts = []
    remaining = size
    while remaining:
        part = stream.read(remaining)
        if not part:
            raise OSError(
                'handoff volume ended before its declared length'
            )
        parts.append(part)
        remaining -= len(part)
    if len(parts) == 1:
        return parts[0]
    return b''.join(parts)


# -- degraded reading -----------------------------------------------------


class _HandoffReader:
    """Binary reader that interleaves two of the three volume shares."""

    def __init__(self, paths, manifest, faults):
        self._length = manifest['length']
        self._pairs_left = _pair_length(self._length)
        self._bad_volumes = tuple(faults)
        self._buffer = bytearray()
        self._closed = False
        self._streams = []
        good = [index for index in range(_VOLUME_COUNT) if index not in faults]
        if 0 in good and 1 in good:
            self._kind = 0
            keep = (0, 1)
        elif 0 in good and 2 in good:
            self._kind = 1
            keep = (0, 2)
        else:
            self._kind = 2
            keep = (1, 2)
        self._first = None
        self._second = None
        try:
            self._first = open(os.path.join(paths[keep[0]], VOLUME_NAME), 'rb')
            self._streams.append(self._first)
            self._second = open(os.path.join(paths[keep[1]], VOLUME_NAME), 'rb')
            self._streams.append(self._second)
        except BaseException:
            self.close()
            raise

    @property
    def bad_volumes(self):
        return self._bad_volumes

    @property
    def length(self):
        return self._length

    def _fill(self):
        pairs = min(_PAIR_CHUNK, self._pairs_left)
        if pairs <= 0:
            return
        if self._kind == 0:
            even = _read_exact(self._first, pairs)
            odd = _read_exact(self._second, pairs)
        elif self._kind == 1:
            # Volume 0 plus parity: odd = even XOR parity.
            even = _read_exact(self._first, pairs)
            parity = _read_exact(self._second, pairs)
            odd = _xor_bytes(even, parity)
        else:
            # Volume 1 plus parity: even = odd XOR parity.
            odd = _read_exact(self._first, pairs)
            parity = _read_exact(self._second, pairs)
            even = _xor_bytes(odd, parity)

        out = bytearray(2 * pairs)
        out[0::2] = even
        out[1::2] = odd
        if pairs == self._pairs_left and self._length % 2:
            del out[-1:]
        self._buffer.extend(out)
        self._pairs_left -= pairs

    def read(self, size):
        if type(size) is not int or not 1 <= size <= MAX_READ_BYTES:
            raise ValueError(
                'read size must be an integer in [1, %d]' % MAX_READ_BYTES
            )
        if self._closed:
            raise ValueError('handoff reader is closed')
        while len(self._buffer) < size and self._pairs_left > 0:
            self._fill()
        if not self._buffer:
            return b''
        take = min(size, len(self._buffer))
        chunk = bytes(self._buffer[:take])
        del self._buffer[:take]
        return chunk

    def close(self):
        if self._closed:
            return
        self._closed = True
        for stream in self._streams:
            try:
                stream.close()
            except OSError:
                pass
        self._streams = []
        self._buffer = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
        return False


def open_handoff(volume_dirs, manifest, *, sha256):
    """Open a byte-identical stream while tolerating one faulty volume."""
    paths = _volume_paths(volume_dirs, must_exist=False)
    document = _load_manifest(manifest, sha256)
    faults = _volume_faults(paths, document)
    if len(faults) >= 2:
        raise HandoffUnavailable(faults)
    return _HandoffReader(paths, document, faults)


# -- repair ---------------------------------------------------------------


def repair_handoff(volume_dirs, manifest, volume, *, sha256):
    """Rebuild one faulty volume from the two intact ones."""
    paths = _volume_paths(volume_dirs, must_exist=False)
    document = _load_manifest(manifest, sha256)
    if type(volume) is not int or not 0 <= volume <= 2:
        raise ValueError('volume must be an integer in [0, 2]')

    faults = _volume_faults(paths, document)
    if volume not in faults:
        if faults:
            raise HandoffUnavailable(faults)
        expected = document['volumes'][volume]
        return (volume, expected['length'], expected['sha256'])
    if any(index in faults for index in range(_VOLUME_COUNT) if index != volume):
        raise HandoffUnavailable(faults)

    expected_length = document['volumes'][volume]['length']
    expected_digest = document['volumes'][volume]['sha256']
    other_paths = [
        os.path.join(paths[index], VOLUME_NAME)
        for index in range(_VOLUME_COUNT)
        if index != volume
    ]
    target = os.path.join(paths[volume], VOLUME_NAME)

    descriptor, temporary = tempfile.mkstemp(
        prefix='.handoff-', suffix='.tmp', dir=paths[volume]
    )
    output = None
    left = None
    right = None
    try:
        output = os.fdopen(descriptor, 'wb')
        left = open(other_paths[0], 'rb')
        right = open(other_paths[1], 'rb')
        hasher = hashlib.sha256()
        written = 0
        while written < expected_length:
            size = min(_IO_CHUNK, expected_length - written)
            first = _read_exact(left, size)
            second = _read_exact(right, size)
            rebuilt = _xor_bytes(first, second)
            output.write(rebuilt)
            hasher.update(rebuilt)
            written += len(rebuilt)
        output.close()
        output = None
        digest = hasher.hexdigest()
        if written != expected_length or digest != expected_digest:
            raise ValueError(
                'reconstructed volume %d does not match the manifest' % volume
            )
        os.replace(temporary, target)
        temporary = None
        return (volume, expected_length, digest)
    finally:
        if output is not None:
            try:
                output.close()
            except Exception:
                pass
        for stream in (left, right):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        if temporary is not None:
            _unlink(temporary)
