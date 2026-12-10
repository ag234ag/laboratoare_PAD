import { ObjectId } from 'mongodb';

// Câștigă versiunea mai mare; la egalitate, decide house-ul de origine (ordine lexicografică).
export function compareVersion(incoming, current) {
  const incomingVersion = Number(incoming?._sync?.version || 0);
  const currentVersion = Number(current?._sync?.version || 0);
  if (incomingVersion !== currentVersion) return incomingVersion > currentVersion;
  return String(incoming?._sync?.origin || '') > String(current?._sync?.origin || '');
}

/**
 * Aplică un eveniment pe toate house-urile: alege versiunea câștigătoare dintre
 * eveniment și documentele existente, o scrie unde lipsește sau e mai veche
 * și invalidează cache-ul Redis al fiecărui house.
 *
 * @param {Map<string, import('mongodb').Collection>} clients colecțiile, după houseId
 * @param {{ del: Function }} redis
 * @param {{ document: object }} event
 */
export async function applyEvent(clients, redis, event) {
  const id = new ObjectId(event.document._id);
  const incoming = { ...event.document, _id: id };
  let winner = incoming;
  for (const [, collection] of clients) {
    const current = await collection.findOne({ _id: id });
    if (current && compareVersion(current, winner)) winner = current;
  }

  for (const [houseId, collection] of clients) {
    const current = await collection.findOne({ _id: id });
    if (!current || compareVersion(winner, current)) {
      await collection.replaceOne({ _id: id }, winner, { upsert: true });
    }
    await redis.del(`${houseId}:books:${String(id)}`, `${houseId}:books:list`);
  }
}
