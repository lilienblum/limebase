//! A RESP2 connection selects a named KV store with AUTH <mode/name> <token>.
mod frame;
mod subscriptions;
mod transaction;

use crate::kv::{Catalog, Store};
use frame::{Command, bulk, error, number};
use limebase::kv::{Reply, WatchedKeys};
use std::{
    collections::VecDeque,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use subscriptions::Subscriptions;
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, tcp::OwnedWriteHalf},
    sync::mpsc,
    task::JoinSet,
};
use transaction::Transaction;

static CLIENT_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) async fn serve(listener: TcpListener, catalog: Arc<Catalog>) -> io::Result<()> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            peer = listener.accept() => {
                let (socket, _) = peer?;
                clients.spawn(connection(socket, catalog.clone()));
            }
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
        }
    }
}

struct Session {
    catalog: Arc<Catalog>,
    store: Option<Arc<Store>>,
    id: u64,
    name: Option<Vec<u8>>,
    subscriptions: Subscriptions,
    transaction: Option<Transaction>,
    watches: Vec<WatchedKeys>,
    watch_bytes: usize,
}

type Inbox = mpsc::Receiver<io::Result<Command>>;

async fn connection(socket: TcpStream, catalog: Arc<Catalog>) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let (read, mut write) = socket.into_split();
    let (send, mut inbox) = mpsc::channel(1);
    let reader = async move {
        let mut read = BufReader::new(read);
        while let Some(request) = frame::read(&mut read).await.transpose() {
            let failed = request.is_err();
            if send.send(request).await.is_err() || failed {
                break;
            }
        }
    };
    let mut session = Session {
        catalog,
        store: None,
        id: CLIENT_ID.fetch_add(1, Ordering::Relaxed),
        name: None,
        subscriptions: Subscriptions::default(),
        transaction: None,
        watches: Vec::new(),
        watch_bytes: 0,
    };
    let run = session.run(&mut write, &mut inbox);
    tokio::pin!(run);
    // Returning from the session also cancels any pending socket read.
    tokio::select! {
        result = &mut run => result,
        () = reader => run.await,
    }
}

impl Session {
    async fn run(&mut self, output: &mut OwnedWriteHalf, inbox: &mut Inbox) -> io::Result<()> {
        let mut pending = VecDeque::new();
        loop {
            let incoming = if let Some(cmd) = pending.pop_front() {
                Some(Ok(cmd))
            } else if !self.subscriptions.active() {
                inbox.recv().await
            } else {
                tokio::select! {
                    cmd = inbox.recv() => cmd,
                    event = self.subscriptions.recv() => {
                        output.write_all(&event?).await?;
                        continue;
                    }
                }
            };
            let command = match incoming {
                Some(Ok(command)) => command,
                Some(Err(err)) => {
                    output
                        .write_all(&error(&format!("ERR protocol error: {err}")))
                        .await?;
                    break;
                }
                None => break,
            };
            let (verb, args) = command.split_first().expect("nonempty frame");
            let verb = verb.to_ascii_uppercase();
            if verb == b"QUIT" && args.is_empty() {
                output.write_all(b"+OK\r\n").await?;
                break;
            }
            let blocking = matches!(
                verb.as_slice(),
                b"BLPOP" | b"BRPOP" | b"BLMOVE" | b"BRPOPLPUSH"
            );
            let reply = if blocking
                && !self.subscriptions.active()
                && self.transaction.is_none()
                && let Some(store) = self.store.as_ref()
            {
                match blocked(store, command, &verb, inbox, &mut pending).await {
                    Ok(Some(reply)) => reply,
                    Ok(None) => break,
                    Err(err) => {
                        output.write_all(&error(&format!("ERR {err}"))).await?;
                        break;
                    }
                }
            } else {
                self.command(command, &verb).await
            };
            output.write_all(&reply).await?;
        }
        Ok(())
    }

    async fn command(&mut self, command: Command, verb: &[u8]) -> Vec<u8> {
        let args = &command[1..];
        if verb == b"RESET" && args.is_empty() {
            self.store = None;
            self.name = None;
            self.transaction = None;
            self.subscriptions = Subscriptions::default();
            self.take_watches();
            b"+RESET\r\n".to_vec()
        } else if self.subscriptions.active()
            && !matches!(
                verb,
                b"SUBSCRIBE" | b"UNSUBSCRIBE" | b"PSUBSCRIBE" | b"PUNSUBSCRIBE" | b"PING"
            )
        {
            error("ERR command is not allowed while subscribed")
        } else if let Some(tx) = self.transaction.as_mut()
            && !matches!(verb, b"EXEC" | b"DISCARD" | b"MULTI" | b"WATCH")
        {
            tx.push(verb, command)
        } else if verb == b"HELLO" {
            self.hello(args).await
        } else if verb == b"AUTH" {
            self.auth(args).await
        } else if let Some(store) = self.store.clone() {
            match (verb, args) {
                (b"PING", []) if !self.subscriptions.active() => b"+PONG\r\n".to_vec(),
                (b"PING", []) => bulk_array(&[b"pong", b""]),
                (b"PING", [msg]) if self.subscriptions.active() => bulk_array(&[b"pong", msg]),
                (b"PING" | b"ECHO", [msg]) => {
                    let mut out = Vec::new();
                    bulk(&mut out, msg);
                    out
                }
                (b"SELECT", [db]) if db == b"0" => b"+OK\r\n".to_vec(),
                (b"SELECT", [_]) => error("ERR only database index 0 is supported"),
                (b"INFO", []) => info(),
                (b"CLIENT", _) => self.client_command(args),
                (b"WATCH", []) => error("ERR WATCH requires keys"),
                (b"WATCH", _) if self.transaction.is_some() => error("ERR WATCH inside MULTI"),
                (b"WATCH", keys) => self.watch(&store, keys).await,
                (b"UNWATCH", []) => {
                    self.take_watches();
                    b"+OK\r\n".to_vec()
                }
                (b"MULTI", []) if self.transaction.is_none() => {
                    self.transaction = Some(Transaction::default());
                    b"+OK\r\n".to_vec()
                }
                (b"MULTI", []) => error("ERR MULTI calls cannot be nested"),
                (b"DISCARD", []) => {
                    if self.transaction.take().is_some() {
                        self.take_watches();
                        b"+OK\r\n".to_vec()
                    } else {
                        error("ERR DISCARD without MULTI")
                    }
                }
                (b"EXEC", []) => self.exec(&store).await,
                (b"MULTI" | b"DISCARD" | b"EXEC", _) => {
                    let message = "ERR wrong number of arguments";
                    if let Some(tx) = self.transaction.as_mut() {
                        tx.reject(message)
                    } else {
                        error(message)
                    }
                }
                (b"SUBSCRIBE" | b"UNSUBSCRIBE" | b"PSUBSCRIBE" | b"PUNSUBSCRIBE", _) => {
                    self.subscriptions.change(&store, verb, args)
                }
                _ => encode(store.execute(command).await, false),
            }
        } else {
            error("NOAUTH Authentication required")
        }
    }

    async fn auth(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        self.take_watches();
        let [user, token] = args else {
            return error("ERR AUTH requires mode/name and token");
        };
        match self.catalog.authenticate(user, token).await {
            Ok(store) => {
                self.store = Some(store);
                b"+OK\r\n".to_vec()
            }
            Err(err) => {
                self.store = None;
                error(&err.to_string())
            }
        }
    }

    async fn hello(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        let rest = match args.split_first() {
            None => &[][..],
            Some((protocol, rest)) if protocol == b"2" => rest,
            Some(_) => return error("NOPROTO only RESP2 is supported"),
        };
        match rest {
            [] => (),
            [auth, login @ ..] if auth.eq_ignore_ascii_case(b"AUTH") && login.len() == 2 => {
                let reply = self.auth(login).await;
                if !reply.starts_with(b"+") {
                    return reply;
                }
            }
            _ => return error("ERR unsupported HELLO option"),
        }
        if self.store.is_none() {
            return error("NOAUTH Authentication required");
        }
        let mut out = b"*14\r\n".to_vec();
        for (key, val) in [
            ("server", "limebase"),
            ("version", env!("CARGO_PKG_VERSION")),
            ("mode", "standalone"),
            ("role", "master"),
        ] {
            bulk(&mut out, key.as_bytes());
            bulk(&mut out, val.as_bytes());
        }
        bulk(&mut out, b"proto");
        number(&mut out, b':', 2);
        bulk(&mut out, b"id");
        number(&mut out, b':', self.id);
        bulk(&mut out, b"modules");
        number(&mut out, b'*', 0);
        out
    }

    fn client_command(&mut self, args: &[Vec<u8>]) -> Vec<u8> {
        match args {
            [cmd, name] if cmd.eq_ignore_ascii_case(b"SETNAME") => {
                if !name.iter().all(|b| matches!(b, 33..=126)) {
                    return error("ERR invalid client name");
                }
                self.name = (!name.is_empty()).then(|| name.clone());
                b"+OK\r\n".to_vec()
            }
            [cmd] if cmd.eq_ignore_ascii_case(b"GETNAME") => {
                encode(Ok(Reply::Value(self.name.clone())), false)
            }
            [cmd] if cmd.eq_ignore_ascii_case(b"ID") => {
                let mut out = Vec::new();
                number(&mut out, b':', self.id);
                out
            }
            _ => error("ERR unsupported CLIENT subcommand"),
        }
    }

    fn take_watches(&mut self) -> Vec<WatchedKeys> {
        self.watch_bytes = 0;
        std::mem::take(&mut self.watches)
    }

    async fn watch(&mut self, store: &Arc<Store>, keys: &[Vec<u8>]) -> Vec<u8> {
        let bytes = self.watch_bytes + command_size(keys);
        if self.watches.len() >= 1024 || bytes > frame::MAX_FRAME {
            return error("ERR watched keys exceed limit");
        }
        match store.watch(keys.to_vec()).await {
            Ok(keys) => {
                self.watches.push(keys);
                self.watch_bytes = bytes;
                b"+OK\r\n".to_vec()
            }
            Err(e) => error(&e.to_string()),
        }
    }

    async fn exec(&mut self, store: &Arc<Store>) -> Vec<u8> {
        let Some(tx) = self.transaction.take() else {
            return error("ERR EXEC without MULTI");
        };
        let watches = self.take_watches();
        let Some(commands) = tx.commands() else {
            return error("EXECABORT transaction contains invalid commands");
        };
        match store.transaction(commands, watches).await {
            Ok(None) => b"*-1\r\n".to_vec(),
            Ok(Some(replies)) => encode(Ok(Reply::Nested(replies)), false),
            Err(err) => error(&err.to_string()),
        }
    }
}

// Observe EOF during indefinite waits. Later pipeline commands remain ordered
// and bounded while the client waits for a list element.
async fn blocked(
    store: &Arc<Store>,
    command: Command,
    verb: &[u8],
    inbox: &mut Inbox,
    pending: &mut VecDeque<Command>,
) -> io::Result<Option<Vec<u8>>> {
    let wait = store.execute(command);
    tokio::pin!(wait);
    let mut bytes = pending.iter().map(|cmd| command_size(cmd)).sum::<usize>();
    loop {
        tokio::select! {
            biased;
            next = inbox.recv() => {
                let Some(cmd) = next.transpose()? else { return Ok(None); };
                bytes += command_size(&cmd);
                if bytes > frame::MAX_FRAME || pending.len() >= 1024 {
                    return Err(io::Error::other("blocked pipeline exceeds limit"));
                }
                pending.push_back(cmd);
            },
            result = &mut wait => return Ok(Some(encode(result,matches!(verb, b"BLPOP"|b"BRPOP")))),
        }
    }
}

fn command_size(command: &[Vec<u8>]) -> usize {
    command
        .iter()
        .map(|arg| std::mem::size_of::<Vec<u8>>() + arg.len())
        .sum()
}

fn info() -> Vec<u8> {
    let mut out = Vec::new();
    bulk(
        &mut out,
        concat!(
            "# Server\r\nserver_name:limebase\r\nredis_version:6.2.0\r\nlimebase_version:",
            env!("CARGO_PKG_VERSION"),
            "\r\nloading:0\r\n"
        )
        .as_bytes(),
    );
    out
}

fn bulk_array(values: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    number(&mut out, b'*', values.len());
    for val in values {
        bulk(&mut out, val);
    }
    out
}

fn encode(reply: anyhow::Result<Reply>, null_array: bool) -> Vec<u8> {
    let mut out = Vec::new();
    match reply {
        Ok(reply) => encode_into(&mut out, reply, null_array),
        Err(err) => return error(&err.to_string()),
    }
    out
}

fn encode_into(out: &mut Vec<u8>, reply: Reply, null_array: bool) {
    match reply {
        Reply::Ok => out.extend_from_slice(b"+OK\r\n"),
        Reply::Count(n) => number(out, b':', n),
        Reply::Value(Some(value)) => bulk(out, &value),
        Reply::Value(None) => {
            out.extend_from_slice(if null_array { b"*-1\r\n" } else { b"$-1\r\n" })
        }
        Reply::Array(values) => {
            number(out, b'*', values.len());
            for value in values {
                bulk(out, &value);
            }
        }
        Reply::Nested(values) => {
            number(out, b'*', values.len());
            for value in values {
                encode_into(out, value, false);
            }
        }
        Reply::Status(value) => {
            out.push(b'+');
            out.extend(
                value
                    .into_iter()
                    .map(|b| if matches!(b, b'\n' | b'\r') { b' ' } else { b }),
            );
            out.extend_from_slice(b"\r\n");
        }
        Reply::Error(message) => out.extend(error(&message)),
    }
}
