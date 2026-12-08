#!/bin/sh
set -eu

node <<'NODE'
const fs = require("node:fs");
const { Client } = require("pg");

const client = new Client({ connectionString: process.env.DATABASE_URL });
client.connect()
  .then(async () => {
    const migrations = fs.readdirSync("/app/migrations")
      .filter((file) => file.endsWith(".sql"))
      .sort();
    for (const migration of migrations) {
      await client.query(fs.readFileSync(`/app/migrations/${migration}`, "utf8"));
    }
  })
  .then(() => client.end())
  .catch(async (error) => {
    console.error("Database migration failed:", error);
    await client.end().catch(() => {});
    process.exit(1);
  });
NODE

exec node /app/dist/server.js
