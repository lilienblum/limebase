#include <sqlite3ext.h>

// sqld loads trusted extensions when it opens each native SQLite connection.
int sqlite3_extension_init(sqlite3 *db, char **error, const sqlite3_api_routines *api) {
    return api->exec(db, "PRAGMA fullfsync = ON", 0, 0, error);
}
