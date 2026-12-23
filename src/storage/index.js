import { createSqliteStore } from './sqliteStore.js';
import { createPostgresStore } from './postgresStore.js';

export async function createStore(config) {
  if (config.storeDriver === 'postgres') {
    return createPostgresStore({ databaseUrl: config.databaseUrl, ssl: config.databaseSsl });
  }
  return createSqliteStore({ filePath: config.sqlitePath });
}
