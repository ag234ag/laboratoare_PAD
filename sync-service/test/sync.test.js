import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { ObjectId } from 'mongodb';
import { applyEvent, compareVersion } from '../src/sync.js';

// Copie care păstrează ObjectId-urile (structuredClone le transformă în obiecte simple).
const clone = (d) => ({ ...d, ...(d._sync ? { _sync: { ...d._sync } } : {}) });

function fakeCollection(initial = []) {
  const documents = initial.map((d) => clone(d));
  return {
    documents,
    async findOne({ _id }) {
      const found = documents.find((d) => String(d._id) === String(_id));
      return found ? clone(found) : null;
    },
    async replaceOne({ _id }, document) {
      const index = documents.findIndex((d) => String(d._id) === String(_id));
      if (index >= 0) documents[index] = clone(document);
      else documents.push(clone(document));
    },
  };
}

function fakeRedis() {
  const deleted = [];
  return { deleted, async del(...keys) { deleted.push(...keys); } };
}

const book = (id, version, origin, title = 'Dune') => ({ _id: id, title, _sync: { version, origin } });

describe('compareVersion', () => {
  it('preferă versiunea mai mare', () => {
    assert.equal(compareVersion(book(1, 2, 'house-1'), book(1, 1, 'house-2')), true);
    assert.equal(compareVersion(book(1, 1, 'house-2'), book(1, 2, 'house-1')), false);
  });

  it('la versiuni egale decide house-ul de origine', () => {
    assert.equal(compareVersion(book(1, 5, 'house-2'), book(1, 5, 'house-1')), true);
    assert.equal(compareVersion(book(1, 5, 'house-1'), book(1, 5, 'house-2')), false);
  });

  it('tratează documentul lipsă ca versiunea 0', () => {
    assert.equal(compareVersion(book(1, 1, 'house-1'), null), true);
  });
});

describe('applyEvent', () => {
  it('replică un document nou pe toate house-urile și golește cache-ul fiecăruia', async () => {
    const id = new ObjectId();
    const clients = new Map([['house-1', fakeCollection()], ['house-2', fakeCollection()]]);
    const redis = fakeRedis();

    await applyEvent(clients, redis, { document: { ...book(id.toHexString(), 10, 'house-1') } });

    for (const [, collection] of clients) {
      assert.equal(collection.documents.length, 1);
      assert.equal(collection.documents[0].title, 'Dune');
      assert.ok(collection.documents[0]._id instanceof ObjectId);
    }
    assert.deepEqual(redis.deleted.sort(), [
      `house-1:books:${id}`, 'house-1:books:list', `house-2:books:${id}`, 'house-2:books:list',
    ].sort());
  });

  it('nu suprascrie o versiune mai nouă cu un eveniment mai vechi', async () => {
    const id = new ObjectId();
    const newer = book(id, 20, 'house-2', 'Titlu nou');
    const clients = new Map([['house-1', fakeCollection()], ['house-2', fakeCollection([newer])]]);

    await applyEvent(clients, fakeRedis(), { document: { ...book(id.toHexString(), 10, 'house-1', 'Titlu vechi') } });

    for (const [, collection] of clients) {
      assert.equal(collection.documents[0].title, 'Titlu nou');
      assert.equal(collection.documents[0]._sync.version, 20);
    }
  });

  it('propagă ștergerea logică', async () => {
    const id = new ObjectId();
    const clients = new Map([['house-1', fakeCollection([book(id, 1, 'house-1')])], ['house-2', fakeCollection([book(id, 1, 'house-1')])]]);

    await applyEvent(clients, fakeRedis(), { document: { ...book(id.toHexString(), 2, 'house-1'), _deleted: true } });

    for (const [, collection] of clients) assert.equal(collection.documents[0]._deleted, true);
  });
});
