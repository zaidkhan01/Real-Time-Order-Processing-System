const { randomUUID } = require("crypto");

function buildEvent(eventType, payload) {
  return {
    eventId: randomUUID(),
    eventType,
    version: "v1",
    timestamp: new Date().toISOString(),
    payload,
  };
}

module.exports = buildEvent;
