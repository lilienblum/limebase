# KV HTTP API

Send a JSON command array in an authenticated POST to `/kv/disk/<name>/` or `/kv/memory/<name>/`. Use the same bearer token as SQL. The response contains either `result` or `error`.

| KV command                                      | Behavior                                                                                               |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `GET key`                                       | Returns the value, or null for absent and expired keys.                                                |
| `SET key value [EX seconds \| PX milliseconds]` | Atomically replaces the value and its expiry. Omitting expiry clears the previous TTL.                 |
| `DEL key [key ...]`                             | Returns the number of live keys removed.                                                               |
| `EXPIRE key seconds`                            | Returns 1 for a live key or 0 for a missing key. A nonpositive timeout deletes a live key immediately. |

Expiry uses the server’s absolute wall-clock time and applies immediately after restore. Other commands and options return errors.

POST an array of command arrays to `/kv/<mode>/<name>/pipeline` to receive an ordered array of replies. Each command commits independently, including commands that follow an error. Pipelines accept up to 1,024 commands and have a 32 MiB serialized reply budget. A reply that exceeds the remaining budget returns an error. Later commands still execute.
