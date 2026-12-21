import assert from 'node:assert/strict';

export async function checkS3FileIO(io, multipart, prefix) {
  const immutable = prefix + '/object';
  const stagedLocation = prefix + '/multipart';
  const owned = [];
  const bytes = Uint8Array.of(1, 2, 3, 4);
  try {
    await io.write(immutable, bytes);
    owned.push(immutable);
    assert.deepEqual(await io.readRange(immutable, 1n, 2), bytes.slice(1, 3));
    await assert.rejects(
      io.write(immutable, Uint8Array.of(0)),
      (error) => error.$metadata?.httpStatusCode === 412,
    );
    assert.deepEqual(await io.readBounded(immutable, 4), bytes);
    await assert.rejects(io.readBounded(immutable, 3), /read limit/);

    const staged = await multipart.createWriter(stagedLocation);
    assert.ok(staged, 'Expected a multipart writer');
    let finished = false;
    try {
      const part = Buffer.alloc(5 * 1024 ** 2, 8);
      await staged.append(part);
      await staged.append(Uint8Array.of(13, 21));
      await assert.rejects(
        io.size(stagedLocation),
        (error) => error.$metadata?.httpStatusCode === 404,
      );
      await staged.finish();
      finished = true;
      owned.push(stagedLocation);
      assert.equal(await io.size(stagedLocation), BigInt(part.length + 2));
      assert.deepEqual(
        await io.readRange(stagedLocation, BigInt(part.length - 1), 3),
        Uint8Array.of(8, 13, 21),
      );
    } finally {
      if (!finished) {
        await staged.abort();
      }
    }
  } finally {
    await Promise.all(owned.map((location) => io.delete(location)));
  }
}
