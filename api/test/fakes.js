// Înlocuitori în memorie pentru MongoDB, Redis și RabbitMQ, folosiți doar în teste.

// Copie care păstrează ObjectId-urile (structuredClone le transformă în obiecte simple).
const clone = (d) => ({ ...d, ...(d._sync ? { _sync: { ...d._sync } } : {}) });

const sameId = (a, b) => String(a) === String(b);

function matches(document, filter = {}) {
  if (filter._id !== undefined && !sameId(document._id, filter._id)) return false;
  if (filter._deleted?.$ne !== undefined && document._deleted === filter._deleted.$ne) return false;
  return true;
}

export function fakeCollection(initial = []) {
  const documents = initial.map((d) => clone(d));
  return {
    documents,
    find(filter) {
      return { toArray: async () => documents.filter((d) => matches(d, filter)).map((d) => clone(d)) };
    },
    async findOne(filter) {
      const found = documents.find((d) => matches(d, filter));
      return found ? clone(found) : null;
    },
    async insertOne(document) {
      documents.push(clone(document));
    },
    async replaceOne(filter, document, options = {}) {
      const index = documents.findIndex((d) => matches(d, filter));
      if (index >= 0) documents[index] = clone(document);
      else if (options.upsert) documents.push(clone(document));
    },
  };
}

export function fakeRedis() {
  const store = new Map();
  return {
    store,
    async get(key) { return store.get(key) ?? null; },
    async set(key, value) { store.set(key, value); },
    async del(...keys) { keys.flat().forEach((key) => store.delete(key)); },
  };
}

export function fakePublisher() {
  const events = [];
  const publish = async (event, priority) => { events.push({ event, priority }); };
  return { events, publish };
}
