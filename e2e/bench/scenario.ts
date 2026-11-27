export const scenario = {
  rounds: 3,
  workers: 8,
  loadWindowMs: 10_000,
  userCount: 2048,
  ordersPerUser: 8,
  warmupRequests: 5,
  requestsPerOperation: 100,
  writesPerRoute: 24,
  batchCommits: 16,
  readsPerRoute: 64,
};

export const setup = [
  `CREATE TABLE users (
     id INTEGER PRIMARY KEY, display_name TEXT NOT NULL, email TEXT NOT NULL,
     loyalty_points INTEGER NOT NULL DEFAULT 0
   )`,
  `CREATE TABLE orders (
     id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
     total_cents INTEGER NOT NULL, status TEXT NOT NULL
   )`,
  "CREATE INDEX orders_by_user ON orders(user_id, id DESC)",
  `WITH RECURSIVE ids(id) AS (
     VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id < ${scenario.userCount}
   ) INSERT INTO users(id, display_name, email)
     SELECT id, 'User ' || id, 'user' || id || '@example.test' FROM ids`,
  `WITH RECURSIVE slots(n) AS (
     VALUES(1) UNION ALL SELECT n+1 FROM slots WHERE n < ${scenario.ordersPerUser}
   ) INSERT INTO orders(id, user_id, total_cents, status)
     SELECT (u.id-1)*${scenario.ordersPerUser}+n, u.id, 1000+u.id+n, 'paid'
     FROM users AS u CROSS JOIN slots`,
];

export const getUser = "SELECT id, display_name, email FROM users WHERE id = ?";
export const getUserWithOrders = `
  SELECT u.id, u.display_name, u.email, o.id, o.total_cents, o.status
  FROM users AS u JOIN orders AS o ON o.user_id = u.id
  WHERE u.id = ? ORDER BY o.id DESC LIMIT 5`;
export const updateUser = "UPDATE users SET display_name = ? WHERE id = ?";
export const placeOrder =
  "INSERT INTO orders(user_id, total_cents, status) VALUES (?, ?, 'pending')";

export const getPoints = "SELECT loyalty_points FROM users WHERE id = ?";
export const addPoints =
  "UPDATE users SET loyalty_points = loyalty_points + 1 WHERE id = ?";
export const batchUpdate =
  "UPDATE users SET loyalty_points = loyalty_points + 1 WHERE id BETWEEN 2 AND 33";
export const checkTotals =
  "SELECT count(*), sum(loyalty_points), (SELECT count(*) FROM orders) FROM users";
