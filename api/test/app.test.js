import assert from 'node:assert/strict';
import { after, before, beforeEach, describe, it } from 'node:test';
import { ObjectId } from 'mongodb';
import { createApp, priorityValue } from '../src/app.js';
import { fakeCollection, fakePublisher, fakeRedis } from './fakes.js';

let server;
let baseUrl;
let books;
let redis;
let publisher;
let ready;

before(async () => {
  // Aplicația primește obiectele prin closure, ca fiecare test să poată porni de la zero.
  const app = createApp({
    books: { find: (f) => books.find(f), findOne: (f) => books.findOne(f), insertOne: (d) => books.insertOne(d), replaceOne: (...a) => books.replaceOne(...a) },
    redis: { get: (k) => redis.get(k), set: (k, v, o) => redis.set(k, v, o), del: (...k) => redis.del(...k) },
    publish: (event, priority) => publisher.publish(event, priority),
    houseId: 'house-1',
    isReady: () => ready,
    podName: 'test-pod',
  });
  await new Promise((resolve) => { server = app.listen(0, '127.0.0.1', resolve); });
  baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(() => new Promise((resolve) => server.close(resolve)));

beforeEach(() => {
  books = fakeCollection();
  redis = fakeRedis();
  publisher = fakePublisher();
  ready = true;
});

const json = (body, headers = {}) => ({
  headers: { 'Content-Type': 'application/json', Accept: 'application/json', ...headers },
  body: JSON.stringify(body),
});

async function createBook(body = { title: 'Dune', author: 'Frank Herbert' }, headers = {}) {
  const response = await fetch(`${baseUrl}/books`, { method: 'POST', ...json(body, headers) });
  return { response, body: await response.json() };
}

describe('healthz', () => {
  it('returnează 200 și house-ul când aplicația e pregătită', async () => {
    const response = await fetch(`${baseUrl}/healthz`);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { ready: true, houseId: 'house-1' });
    assert.equal(response.headers.get('x-api-pod'), 'test-pod');
  });

  it('returnează 503 când aplicația nu e pregătită', async () => {
    ready = false;
    const response = await fetch(`${baseUrl}/healthz`);
    assert.equal(response.status, 503);
  });
});

describe('POST /books', () => {
  it('creează cartea, ascunde câmpurile interne și publică evenimentul de sincronizare', async () => {
    const { response, body } = await createBook({ title: 'Dune', author: 'Frank Herbert', isbn: '123' });
    assert.equal(response.status, 201);
    assert.equal(body.title, 'Dune');
    assert.equal(body.isbn, '123');
    assert.ok(ObjectId.isValid(body.id));
    assert.equal(body._sync, undefined);
    assert.equal(body._deleted, undefined);

    assert.equal(books.documents.length, 1);
    assert.equal(books.documents[0]._sync.origin, 'house-1');

    assert.equal(publisher.events.length, 1);
    const [{ event, priority }] = publisher.events;
    assert.equal(event.operation, 'upsert');
    assert.equal(event.source, 'house-1');
    assert.equal(event.document._id, body.id);
    assert.equal(priority, 5);
  });

  it('folosește prioritatea 10 pentru X-Priority: high', async () => {
    await createBook(undefined, { 'X-Priority': 'HIGH' });
    assert.equal(publisher.events[0].priority, 10);
  });

  it('respinge cartea fără autor cu 400, fără să scrie sau să publice', async () => {
    const { response, body } = await createBook({ title: 'Fără autor' });
    assert.equal(response.status, 400);
    assert.match(body.error, /title and author/);
    assert.equal(books.documents.length, 0);
    assert.equal(publisher.events.length, 0);
  });

  it('acceptă corp XML', async () => {
    const response = await fetch(`${baseUrl}/books`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/xml', Accept: 'application/json' },
      body: '<book><title>Solaris</title><author>Stanislaw Lem</author></book>',
    });
    assert.equal(response.status, 201);
    assert.equal((await response.json()).author, 'Stanislaw Lem');
  });

  it('returnează 415 pentru alt Content-Type', async () => {
    const response = await fetch(`${baseUrl}/books`, {
      method: 'POST', headers: { 'Content-Type': 'text/plain' }, body: 'title=x',
    });
    assert.equal(response.status, 415);
  });
});

describe('GET /books', () => {
  it('servește lista din MongoDB (MISS), apoi din Redis (HIT)', async () => {
    await createBook();
    const first = await fetch(`${baseUrl}/books`);
    assert.equal(first.headers.get('x-cache'), 'MISS');
    assert.equal((await first.json()).books.length, 1);

    const second = await fetch(`${baseUrl}/books`);
    assert.equal(second.headers.get('x-cache'), 'HIT');
    assert.equal((await second.json()).books.length, 1);
  });

  it('invalidează cache-ul listei după o scriere', async () => {
    await fetch(`${baseUrl}/books`);
    assert.ok(redis.store.has('house-1:books:list'));
    await createBook();
    assert.equal(redis.store.has('house-1:books:list'), false);
  });

  it('răspunde în XML când Accept cere XML', async () => {
    await createBook();
    const response = await fetch(`${baseUrl}/books`, { headers: { Accept: 'application/xml' } });
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type'), /application\/xml/);
    assert.match(await response.text(), /<title>Dune<\/title>/);
  });

  it('returnează 406 pentru un Accept nesuportat', async () => {
    const response = await fetch(`${baseUrl}/books`, { headers: { Accept: 'image/png' } });
    assert.equal(response.status, 406);
  });
});

describe('GET /books/:id', () => {
  it('returnează 400 pentru un id invalid', async () => {
    const response = await fetch(`${baseUrl}/books/nu-e-id`);
    assert.equal(response.status, 400);
  });

  it('returnează 404 pentru o carte inexistentă', async () => {
    const response = await fetch(`${baseUrl}/books/${new ObjectId()}`);
    assert.equal(response.status, 404);
  });

  it('returnează cartea și o pune în cache', async () => {
    const { body: created } = await createBook();
    const response = await fetch(`${baseUrl}/books/${created.id}`);
    assert.equal(response.status, 200);
    assert.equal((await response.json()).title, 'Dune');
    assert.ok(redis.store.has(`house-1:books:${created.id}`));
  });
});

describe('PUT și PATCH /books/:id', () => {
  it('PUT creează cartea dacă nu există (upsert)', async () => {
    const id = new ObjectId().toHexString();
    const response = await fetch(`${baseUrl}/books/${id}`, { method: 'PUT', ...json({ title: 'Nou', author: 'Autor' }) });
    assert.equal(response.status, 200);
    assert.equal((await response.json()).id, id);
    assert.equal(books.documents.length, 1);
  });

  it('PATCH modifică doar câmpurile trimise și crește versiunea', async () => {
    const { body: created } = await createBook();
    const before = books.documents[0]._sync.version;
    const response = await fetch(`${baseUrl}/books/${created.id}`, { method: 'PATCH', ...json({ title: 'Dune Messiah' }) });
    const body = await response.json();
    assert.equal(response.status, 200);
    assert.equal(body.title, 'Dune Messiah');
    assert.equal(body.author, 'Frank Herbert');
    assert.ok(books.documents[0]._sync.version > before);
  });

  it('PATCH returnează 404 pentru o carte inexistentă', async () => {
    const response = await fetch(`${baseUrl}/books/${new ObjectId()}`, { method: 'PATCH', ...json({ title: 'x' }) });
    assert.equal(response.status, 404);
  });
});

describe('DELETE /books/:id', () => {
  it('face ștergere logică: cartea dispare din API, dar rămâne marcată pentru sincronizare', async () => {
    const { body: created } = await createBook();
    const response = await fetch(`${baseUrl}/books/${created.id}`, { method: 'DELETE', headers: { Accept: 'application/json' } });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { deleted: true, id: created.id });

    assert.equal(books.documents[0]._deleted, true);
    assert.equal(publisher.events.at(-1).event.document._deleted, true);
    assert.equal((await fetch(`${baseUrl}/books/${created.id}`)).status, 404);
    assert.equal((await (await fetch(`${baseUrl}/books`)).json()).books.length, 0);
  });

  it('returnează 404 la a doua ștergere', async () => {
    const { body: created } = await createBook();
    await fetch(`${baseUrl}/books/${created.id}`, { method: 'DELETE' });
    const response = await fetch(`${baseUrl}/books/${created.id}`, { method: 'DELETE' });
    assert.equal(response.status, 404);
  });
});

describe('priorityValue', () => {
  const req = (value) => ({ get: () => value });
  it('mapează high la 10 și orice altceva la 5', () => {
    assert.equal(priorityValue(req('high')), 10);
    assert.equal(priorityValue(req('normal')), 5);
    assert.equal(priorityValue(req(undefined)), 5);
  });
});
