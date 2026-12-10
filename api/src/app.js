import express from 'express';
import { XMLBuilder, XMLParser } from 'fast-xml-parser';
import { ObjectId } from 'mongodb';
import swaggerUi from 'swagger-ui-express';
import openApiDocument from './openapi.js';

export function parseRequestBody(req) {
  if (req.is('application/xml') || req.is('text/xml')) {
    const parser = new XMLParser({ ignoreAttributes: false });
    const parsed = parser.parse(req.body.toString('utf8'));
    return parsed.book ?? parsed;
  }
  if (req.is('application/json')) return req.body;
  const error = new Error('Content-Type must be application/json or application/xml');
  error.status = 415;
  throw error;
}

export function sendResponse(req, res, status, value) {
  const accepted = req.accepts(['json', 'xml']);
  if (!accepted) return res.status(406).json({ error: 'Accept must be application/json or application/xml' });
  if (accepted === 'xml') {
    const builder = new XMLBuilder({ format: true, ignoreAttributes: false });
    res.status(status).type('application/xml').send(builder.build({ response: value }));
    return;
  }
  res.status(status).json(value);
}

export function asPublicBook(document) {
  if (!document) return document;
  const { _sync, _deleted, ...book } = document;
  return { ...book, id: String(book._id) };
}

export function priorityValue(req) {
  return String(req.get('X-Priority') || 'normal').toLowerCase() === 'high' ? 10 : 5;
}

/**
 * Construiește aplicația Express. Dependențele externe sunt primite ca parametri,
 * ca rutele să poată fi testate fără MongoDB, Redis sau RabbitMQ.
 *
 * @param {object} deps
 * @param {import('mongodb').Collection} deps.books colecția MongoDB
 * @param {{ get: Function, set: Function, del: Function }} deps.redis clientul Redis
 * @param {(event: object, priority: number) => Promise<void>} deps.publish publică evenimentul de sincronizare
 * @param {string} deps.houseId
 * @param {() => boolean} [deps.isReady]
 * @param {string} [deps.podName]
 */
export function createApp({ books, redis, publish, houseId, isReady = () => true, podName = 'local' }) {
  const cacheKey = (suffix) => `${houseId}:books:${suffix}`;

  async function clearBookCache(id) {
    await redis.del(cacheKey(id));
    await redis.del(cacheKey('list'));
  }

  function publishChange(req, operation, document) {
    const event = {
      eventId: new ObjectId().toHexString(),
      operation,
      source: houseId,
      document: { ...document, _id: String(document._id) },
    };
    return publish(event, priorityValue(req));
  }

  const app = express();
  app.use(express.json({ limit: '1mb' }));
  app.use(express.raw({ type: ['application/xml', 'text/xml'], limit: '1mb' }));
  app.use((_req, res, next) => {
    res.setHeader('X-API-Pod', podName);
    next();
  });

  app.get('/healthz', (_req, res) => {
    const ready = isReady();
    res.status(ready ? 200 : 503).json({ ready, houseId });
  });
  app.get('/openapi.json', (_req, res) => res.json(openApiDocument));
  app.use('/docs', swaggerUi.serve, swaggerUi.setup(openApiDocument, { explorer: true }));

  app.get('/books', async (req, res, next) => {
    try {
      const cached = await redis.get(cacheKey('list'));
      if (cached) {
        res.setHeader('X-Cache', 'HIT');
        return sendResponse(req, res, 200, { books: JSON.parse(cached) });
      }
      res.setHeader('X-Cache', 'MISS');
      const documents = await books.find({ _deleted: { $ne: true } }).toArray();
      const result = documents.map(asPublicBook);
      await redis.set(cacheKey('list'), JSON.stringify(result), { EX: 30 });
      return sendResponse(req, res, 200, { books: result });
    } catch (error) { return next(error); }
  });

  app.get('/books/:id', async (req, res, next) => {
    try {
      if (!ObjectId.isValid(req.params.id)) return sendResponse(req, res, 400, { error: 'Invalid book id' });
      const key = cacheKey(req.params.id);
      const cached = await redis.get(key);
      if (cached) {
        res.setHeader('X-Cache', 'HIT');
        return sendResponse(req, res, 200, JSON.parse(cached));
      }
      res.setHeader('X-Cache', 'MISS');
      const document = await books.findOne({ _id: new ObjectId(req.params.id), _deleted: { $ne: true } });
      if (!document) return sendResponse(req, res, 404, { error: 'Book not found' });
      const result = asPublicBook(document);
      await redis.set(key, JSON.stringify(result), { EX: 60 });
      return sendResponse(req, res, 200, result);
    } catch (error) { return next(error); }
  });

  app.post('/books', async (req, res, next) => {
    try {
      const body = parseRequestBody(req);
      if (!body?.title || !body?.author) return sendResponse(req, res, 400, { error: 'title and author are required' });
      const now = Date.now();
      const document = {
        _id: new ObjectId(), title: String(body.title), author: String(body.author),
        ...(body.isbn ? { isbn: String(body.isbn) } : {}),
        createdAt: new Date(now).toISOString(), updatedAt: new Date(now).toISOString(),
        _sync: { version: now, origin: houseId }, _deleted: false,
      };
      await books.insertOne(document);
      await publishChange(req, 'upsert', document);
      await clearBookCache(String(document._id));
      return sendResponse(req, res, 201, asPublicBook(document));
    } catch (error) { return next(error); }
  });

  async function writeBook(req, res, next, partial) {
    try {
      if (!ObjectId.isValid(req.params.id)) return sendResponse(req, res, 400, { error: 'Invalid book id' });
      const body = parseRequestBody(req);
      const current = await books.findOne({ _id: new ObjectId(req.params.id) });
      if ((!current || current._deleted) && partial) return sendResponse(req, res, 404, { error: 'Book not found' });
      const now = Math.max(Date.now(), Number(current?._sync?.version || 0) + 1);
      const document = {
        ...(current || {}),
        ...(partial ? body : { title: body?.title, author: body?.author, ...(body?.isbn ? { isbn: body.isbn } : {}) }),
        _id: new ObjectId(req.params.id),
        createdAt: current?.createdAt || new Date(now).toISOString(),
        updatedAt: new Date(now).toISOString(),
        _sync: { version: now, origin: houseId },
        _deleted: false,
      };
      if (!document.title || !document.author) return sendResponse(req, res, 400, { error: 'title and author are required' });
      await books.replaceOne({ _id: document._id }, document, { upsert: true });
      await publishChange(req, 'upsert', document);
      await clearBookCache(req.params.id);
      return sendResponse(req, res, 200, asPublicBook(document));
    } catch (error) { return next(error); }
  }

  app.put('/books/:id', (req, res, next) => writeBook(req, res, next, false));
  app.patch('/books/:id', (req, res, next) => writeBook(req, res, next, true));

  app.delete('/books/:id', async (req, res, next) => {
    try {
      if (!ObjectId.isValid(req.params.id)) return sendResponse(req, res, 400, { error: 'Invalid book id' });
      const current = await books.findOne({ _id: new ObjectId(req.params.id) });
      if (!current || current._deleted) return sendResponse(req, res, 404, { error: 'Book not found' });
      const now = Math.max(Date.now(), Number(current._sync?.version || 0) + 1);
      const document = { ...current, updatedAt: new Date(now).toISOString(), _deleted: true, _sync: { version: now, origin: houseId } };
      await books.replaceOne({ _id: current._id }, document);
      await publishChange(req, 'upsert', document);
      await clearBookCache(req.params.id);
      return sendResponse(req, res, 200, { deleted: true, id: req.params.id });
    } catch (error) { return next(error); }
  });

  app.use((error, _req, res, _next) => {
    console.error(error);
    res.status(error.status || 500).json({ error: error.status ? error.message : 'Internal server error' });
  });

  return app;
}
