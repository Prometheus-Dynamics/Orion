# The comm core

The always-up program: every way in and out of a board. This page describes it as it is built,
crate by crate.

## The server

`crates/comm/server` (`orion-server`). Everything a connection goes through before a service sees
it.

**Carriers** bring connections. A connection says who is on the other end (socket credentials, a
verified key, a link's device, or nothing), which roles it may ask for, whether descriptors can
travel on it, and moves whole frames. The server knows nothing else about it.

**Sessions.** A connection becomes a session with `Hello` and `Welcome`. A session has:

- a bounded outbox (`comm.outbox_bytes`, 256 KiB): what waits to be sent to it. A frame that
  must be sent and does not fit drops the session: it was not reading. A request passed on to
  node logic is not such a frame. When node logic's outbox has no room for it, the request is
  refused to its sender as `busy` and node logic goes on, so one client's traffic never has
  node logic dropped. Node logic keeps what it passes to a program that receives files within
  that program's outbox the same way. What is left to drop node logic is node logic itself not
  taking a frame for `comm.write_ms`, which the comm core warns about by name. A push keeps six
  chunks of 32 KiB on their way (`docs/client.md`); below that, pushes are slowed by being
  turned away, not lost;
- a deadline to say hello (`comm.hello_ms`, 5 s);
- a heartbeat (`comm.heartbeat_ms`, 2 s), and a deadline to be heard from (`comm.idle_ms`). Zero,
  the default, is three heartbeats, and never under one second. A value that is set must be at
  least that, or the settings are refused at load with the number it must reach: a client pings
  twice a heartbeat, less than three heartbeats leaves no room for one late ping, and under a
  second a loaded board's scheduler alone can use up. `Welcome` carries both, and a client gives
  up on a comm core it has not heard from for as long. A slow link sets them longer;
- a deadline for each frame to be taken (`comm.write_ms`, 5 s). A session that misses it is
  dropped with the frame's kind and the bytes waiting behind it. A session whose connection
  fails while a frame is written to it is dropped with that error instead: the two are told
  apart.

There can be `comm.max_sessions` (256) at once. One more is told `Busy` and let go.

**A session lives only while its program pumps it.** The comm core sends no pings. It hears a
session when the program's client sends one, and the client sends one only while the program
waits on the session or calls into it. A program that stops doing that, for longer than the idle
time, is quiet, however alive its process is.

**What being quiet does depends on how the session came in.**

- *Over a network, a link, CAN or a WebSocket* the other end can be gone without a word, so a
  session quiet for the idle time is ended.
- *A program on the board, over the Unix socket* (node logic's session too) is never ended for
  being quiet. Its socket says so the moment the other end is closed, so a quiet one is a
  program that is busy or stopped, not one that is gone, and dropping it would take down its
  topics, actions and leases for nothing. Once quiet past the idle time it is logged once
  ("has been quiet for N ms ... its program is not pumping it"), it is seen as quiet
  (`SessionInfo::quiet_since`, and the count `quiet` on the `orion.comm` topic), and when it
  speaks again that is logged ("is heard again after N ms"). Every service is told both edges
  (`Service::quiet`), and the relay passes them to node logic as `NodeQuiet` for a session it
  was passed a request from: that is how a lease the program holds can be taken by another while
  it is quiet (see leases in `node.md`). It ends when its socket is closed,
  when it does not take a frame within the write deadline, or on a damaged frame.
- *Whether a session is a program on the board* is the connection's own say
  (`Connection::local`), with no default: a type that wraps connections, like the comm core's
  own list of carriers, has to say what its inner one says, and the compiler holds it to that.
  `Service::quiet` has no default for the same reason: a service that wraps another (the device
  gateway's watch over the relay) passes it on.
- *A session ends when every process holding its socket has closed it.* A child the program
  forked, or a process it passed the descriptor to, holds it open, and the comm core sees no
  hang-up until they are gone too.

**Every session the comm core ends is logged at `warn`** with its name, who it was, and why, with
the numbers: no hello within the deadline; quiet for how long against which idle time; a damaged
frame; a frame sent out of turn; a hello turned away; an outbox that was full (the frame's kind
and size, and how much was waiting of how much); a frame not taken within the write deadline; a
request that made a service panic; or the reason a service gave (the relay: another node logic
attached). A session its own program closed is not logged. The last 16 are kept
(`Comm::drops`).

**Services** answer kinds. A service is three functions that return at once:

- `asks` reads a frame and says what it asks for and who may ask it. That is all the check is told.
- `handle` is called with a `Checked<Incoming>`. Only the server can make one, after the check, so
  no service can be reached around it.
- `closed` is told when a session is gone.

A frame of a kind no service answers is refused as `unsupported`, so a newer client asking an older
comm core for something it does not serve hears so at once. A `Hello` of another wire revision is
turned away with both revisions, and every `Welcome` names this build's additive level
(`docs/wire.md`).

**What a session that misbehaves does to the others: nothing.**

| It | What happens |
| --- | --- |
| Floods requests | Its reader is one task taking turns: it yields every 32 frames |
| Does not read its answers | Its outbox fills. An answer that cannot be queued closes it |
| Does not read a stream | Frames marked droppable are dropped and counted. It is closed at its write deadline |
| Goes quiet | Closed at `comm.idle_ms` (three heartbeats), unless it is a program on the board's socket: that one is kept, logged and seen as quiet |
| Never says hello | Closed at the hello deadline |
| Sends a frame that makes a service panic | That session is closed. The service keeps serving |
| Sends a bad frame, a second hello, another protocol version | Closed, with a `Reject` where one applies. On a link a second hello begins the next session instead (see Links) |
| Sends something else where its hello was due | Closed, with `Reject { NoSession }` |

Everything is on one thread. Nothing allocates per request once a session is open: the read
buffer, the outbox and the timers belong to the session.

`orion_server::mem` is a carrier in memory, for tests of every service.

## The same-board carrier

`crates/comm/unix` (`orion-unix`). One Unix socket (`socket`, `/run/orion/orion.sock`). Every
program on the board connects once and keeps the connection.

- A `socket` longer than 107 bytes (`orion_unix::SOCKET_PATH_MAX`) is refused before anything
  is touched, with words naming the path, its length and the limit.

- A frame is `[u32 length][frame]` in one `sendmsg`, with descriptors attached to it. A frame must
  fit the socket's buffer, which the default 64 KiB limit does.
- Who is connecting comes from the kernel (`SO_PEERCRED`): a user id and a group id. The socket's
  permission bits decide who can connect at all.
- Any program may be a client, a provider or an executor. Only root and the configured node users
  may be the node logic.
- Binding looks at what is at the path first. A socket nobody answers is replaced. A socket
  somebody answers is another comm core, and is left to it. Anything that is not a socket is never
  touched.
- A send the socket takes only part of is finished as plain bytes, so a reader that is a little
  behind still gets every frame whole.

### Apps

An app is a program on the board that is not trusted as the rest of it is: an add-on. With
security on, a program whose group is one `socket.app_groups` names is one
(`Principal::App`, `app:<uid>` in the audit log), and a policy that admits programs on the
board (`Admits::LOCAL`) does not admit it. Root is never one, whatever its group. With
security off nothing is: every program on the board is as good as any other.

| An app may | It may not |
| --- | --- |
| connect as a client and a provider | be node logic or an executor |
| declare topics, and subscribe to any | change the NT4 gateway, the host name, the links or what is announced |
| read the records | write any but its own resource's: no lease, no workload |
| offer a resource no other program has offered since node logic started, and actions on it | offer an action on the board, or on another program's resource |
| run an action whose policy says `Admits::APP` | run any other, or one on another board |
| | push, pull or offer files, or have a shell |

- **The group is the one the program runs as**, its primary group, as the kernel gives it
  when the program connects. So a program in a group of its own must not be able to take on
  another: its unit has `NoNewPrivileges=yes` and `RestrictSUIDSGID=yes`, and the group that
  opens the socket is a supplementary one.
- A group that is not on the board is said as an error at the start, and changes nothing.
- **A topic's ring is never an app's and another program's.** An app may not declare a topic
  another program left while its ring is there, and a program that declares one an app left is
  given a new ring. A name nobody has is anyone's: an app may publish under it, and the
  program it was meant for is refused `already exists` until the app's session ends.

## The topic broker

`crates/comm/broker` (`orion-broker`). A topic is a ring in shared memory (`docs/ring.md`). The
broker does set-up and nothing else: after it, a publish is a memory write and a wake between two
programs, and the broker handles no request until someone connects, subscribes or leaves.

| Request | What the broker does |
| --- | --- |
| `Declare` | Makes the ring from the declaration. Answers `Opened` with the write end |
| `Subscribe`, with the subscriber's doorbell attached | Sends the topic's declaration, then `Opened` with a read end. Passes the doorbell (`Bell`) and the subscriber's request (`Demand`) to the publisher. Sets the count in the ring |
| `Subscribe` before the topic exists | Answers `TopicState: Waiting`. The declaration and `Opened` follow when someone declares it |
| `Unsubscribe`, or the subscriber's connection closing | Tells the publisher to drop that doorbell, and the new count |
| `Open` | A read end without subscribing, for a look. The write end again, for the publisher only |
| `TopicWatch { prefix, end }` | Starts or ends the session's watch on a prefix, let through as opening the prefix. Starting it sends `TopicAnnounce { name, present: true }` for each topic of this board under the prefix that has a ring and a publisher (or is the comm core's own); then `TopicState: Live` naming the request. After that, a topic under it that is declared is announced `present`, and one whose publisher goes is announced not. A session watching two prefixes of one name is told once. Ending a watch it does not have is `not found` |
| `TopicWithdraw` | From the topic's publisher only (anyone else is `not found`): ends its topic while its session goes on. Subscribers are told `PublisherGone`, as when the session ends, and the publisher is answered with the same `TopicState` |

- **Start order does not matter.** A subscriber that comes first waits and is given the ring when
  the topic is declared.
- **A publisher that goes away** leaves its ring. Subscribers are told `PublisherGone`. The same
  declaration again carries on in the same ring (`Live`), so subscribers do nothing. A different
  declaration under the same name replaces the ring, and subscribers are sent the new one under
  the same handle. A second program may not declare a topic that has a publisher.
- **A comm core that restarts** has no rings, but its publishers kept theirs and kept publishing. A
  publisher declares again with its ring's write end attached and the broker adopts it, checking it
  against the declaration. Nothing that was flowing stops.
- **One cap** (`topics.max_bytes`, 16 MiB) bounds all ring memory, and `topics.max` (1024) the
  number of topics. A declaration over either is refused. A topic nobody publishes or subscribes
  to is removed, and its memory with it.
- **Who may**: by default programs on the board, other nodes and devices declare; programs on the
  board, other nodes and operators subscribe.
- **A watch is names only.** It subscribes to nothing: a program that wants a named topic's
  samples subscribes to it, under the same check as any subscribe, so rings, history and slow
  readers are as for any subscriber. One session has one subscription to a topic however many
  of its subscribers ask: subscribing again replaces it, and `Unsubscribe` ends it.
- **A program that cannot map shared memory** is answered `shared_memory: false` and still counts
  as a subscriber. `orion-broker-proxy` carries its samples.

## Publishing on behalf

`crates/comm/broker-proxy` (`orion-broker-proxy`). A program on another board, in a browser or on a
microcontroller cannot map a ring. It declares like anyone else, is answered
`shared_memory: false`, and sends `Sample` or `SampleBatch` messages. The comm core writes them to
the topic's ring and rings the subscribers that are asleep, as a local publisher would. Every
subscriber on the board reads a ring, whoever the publisher is.

- Only a topic's own publisher may send its samples, and only one that was not given the ring. A
  ring has one writer.
- A sample takes no answer. One that cannot be written (a field or size outside the declaration)
  is refused, so a mistake is heard.
- What such a publisher gets back is `Demand`: the subscriber count and the newest subscriber's
  request, on every change. It can stop sampling when nobody listens.
- Nothing allocates per sample. The writer and the doorbells for a topic are rebuilt only when its
  ring, publisher or subscribers change.

## Files from a board

`crates/comm/file-offers` (`orion-file-offers`, feature `offers`). A program on the board offers
the files under a prefix (`FileOffer`), and a client anywhere fetches one by name (`FileFetch`).
The comm core, not node logic, routes, so that a board in recovery can still hand over files.

- **The longest prefix wins.** A fetch goes to the program offering the longest prefix of the
  name, renumbered for that program and with who asked (`caller`) said. A name nothing offers is
  refused as `not found`, "nothing offers <name>".
- **One program a prefix.** The first to offer it holds it until its session ends. Another is
  refused as `busy`, naming the holder, logged, and counted in `FileOffersList.clashes`.
- **The program gives, the client paces.** The program answers with `FileGive` (size and
  digest), then `FileGiveChunk`s from where the client said it was (`from`), keeping at most
  `FETCH_WINDOW` (8) of them on their way past what the client said it has (`FileTaken`). The
  comm core asks for chunks small enough that a window fits in the client's outbox twice over,
  so a client slow to read is never closed for what its program was allowed to send.
- **Each side is told when the other goes.** A fetch whose program's session ends is rejected to
  the client, "the program that offers it went"; one whose client goes is rejected to the
  program, which stops.
- **Who may.** Offering is checked as a write of `files`, by default for programs on the board
  and devices wired to it; fetching and listing as a read of `files`, for programs on the board,
  operators and other nodes. Both need the grant where grants are kept.
- **Bounded.** At most 64 prefixes offered and 256 fetches under way; one more is `busy`.

**The comm core's own files, `orion/`.** What explains a board's trouble from Orion's side,
fetched as any offered file is, running and in recovery, with no login and no program running.
No program may offer `orion/` or a prefix under it: that is refused as `busy`, "… is under
orion/, which the comm core offers", and counted as a clash. `FileOffersList` lists it first,
offered by the comm core.

| Name | Bound | User data | What it is |
| --- | --- | --- | --- |
| `orion/index` | | | the index of the rest, in the format of `docs/client.md` |
| `orion/log` | `log.window_bytes` | yes | the newest lines of the comm core's log, whole |
| `orion/settings` | 64 KiB | no | each setting that was set, `name = value    # file` or `# environment`; the value of one whose name may hold a secret (its last part ends in `key`, or it says secret, password or token) is `(left out)` |
| `orion/last-good.carriers` | 16 KiB | no | the record of the last good start, as recovery reads it |
| `orion/state` | 4 KiB | no | `running` or `flasher`; in recovery, `recovery` and a line `why: …`; running, a line for each network listener ("Where it listens", below), and the host name ("The host name, set over a session", below) |
| `orion/sessions` | 64 KiB | yes | one line a session: its number, name, principal, roles, level, `local` or `remote`, and since when it has been quiet |
| `orion/version` | 4 KiB | no | the version, `rev` (the source revision the builder stamped, or `unknown`: `docs/release.md`), protocol, interface revision and level, and `kinds_sha256`, the digest of every kind's number, concept and name |
| `orion/boards` | 64 KiB | no | the other boards heard on the local network, one line each ("The boards heard", below); only where the board is announced (`mdns`) |

- **Made when asked for, held for a fetch.** A name's bytes are made at its first fetch, cut at
  its bound, and held for 60 seconds: a fetch that broke off and goes on within that time is
  given the same bytes, so its digest holds. After it they are made again. So
  `orion/sessions` can be up to 60 seconds old when read: build no watch on it.
  `orion/boards` and `orion/state` are live: every fetch of one from the start makes it
  again, and only a fetch that goes on from where one broke off is given the bytes that one
  began with. Making `orion/state` is cheap enough to poll: each line is read
  from memory the comm core already holds (each listener's state, the clock's word, each
  alias's claim, the host name, the count of panics contained), with no disk read, no walk
  of a directory and no call that blocks. A line added to it must keep that.
- **The comm core gives them itself,** paced by the client as a program's are; at most 64 at
  once, one more is `busy`. A name it does not have is rejected, "<name>: no such file"; one
  that cannot be read now (no record of a last good start), "<name>: cannot be read now".
- In recovery, when the settings could not be read, `orion/settings` says so and
  `orion/state` says why.

**Files the settings name, `offers.file`.** What a board with no program to offer them still
hands over, in running and in recovery: a file read as it is, or a command's output. Each
prefix is served while no program offers it; a program that offers the same prefix takes it
over for as long as its session lives, without a clash, and the settings serve it again when
that session ends. A fetch under way keeps the side it began with. `FileOffersList` names the
side that serves each prefix now: `Configured`, or the program. `<prefix>index` lists each
prefix's files, as the comm core's own.

`offers.file` (`/etc/orion/offers.conf`), one file a line, `#` beginning a comment:

```text
system/ kernel = command /usr/bin/dmesg bound 262144 timeout 5000
system/ os-release = path /etc/os-release bound 4096
system/ journal = command /usr/bin/journalctl -b -n 2000 bound 1048576 timeout 10000 user-data
```

- **`path /<absolute path>`** is read as it is, up to its bound, and never waited on: what a
  device has not yet is not read. A file that cannot be opened is rejected, saying why.
- **`command /<absolute program> [args]`** runs with no shell, no environment but `PATH`, in
  `/`, with nothing on its input; its output up to its bound is the file. At its bound it is
  ended and what it wrote is the file. It must end within its `timeout` in milliseconds, or it
  is ended and the fetch rejected, "<name>: <program> did not finish in <ms> ms". Closing its
  output is not its end: it is waited for to exit, within the same `timeout`. An exit that
  is not 0 is rejected with its status. Every fetch of a file being made waits for the one run.
- **`user-data`** marks a file that may hold a user's data, in the index.
- **Who runs them.** `offers.user`, the comm core's own user unless it is said. Another user
  needs a comm core that is root: it starts itself as the `offers-command` helper, which
  becomes the user, with its groups, before the command. Under the packaged unit the comm core
  is `orion-comm`: give that user the groups its commands need.
- **Only root says what runs.** The file must be root's and written by no one else, or none
  of it is served: a comm core that would serve it does not start (`offers.file: ...`, and
  so recovery, which says why), and recovery passes it over, saying so in its log. No file is
  no files. A line that is not one says which and why.
- Each file is held 60 seconds after it is made, as the comm core's own are, so a fetch that
  goes on gets the same bytes.

## Samples for subscribers without a ring

A subscriber on another board, or in a browser, cannot map a ring. It subscribes like anyone
else, is told `shared_memory: false`, and is sent each sample as a `Sample` message.
`orion-outbound` sends them. For each such subscription it keeps a reader on the topic's ring,
inside the comm core, from the moment the subscription is made. The publisher writes its ring
and does nothing different.

- **Each subscriber has its own byte limit**, `outbound.max_bytes` (128 KiB). A sample is sent
  only if what already waits to be sent to that session, plus the sample, fits. Otherwise it
  is dropped for that subscriber and counted.
- **After a drop, skip forward to the next independent sample.** A publisher marks a sample
  "others depend on this one": a key frame. Once a subscriber has lost a sample of a field
  that uses the mark, nothing of that field is sent to it until the next marked sample. A
  field that never uses the mark has only independent samples, and the next one is sent.
- **A slow reader hurts nobody else.** Nothing waits: the publisher is never held up, the
  ring is never held, and each other subscriber is sent everything it has room for. A
  subscriber is never closed for being slow at taking samples. One that falls so far behind
  that the ring overwrites what it had not been sent has lost those, like any reader.
- **Woken, not polled.** Publishers ring one doorbell for all such subscribers, as they would
  ring a subscriber's own, and only when the sender is asleep.
- Subscriptions take turns of 256 samples, so one busy topic does not starve another.
- **The newest first, if the topic asks.** A topic declared with `on_subscribe: Latest` sends a
  subscription it starts carrying the newest sample of each field, unless it has expired, before
  anything newer. A subscription carried again because the publisher came back is not sent them
  again. The byte limit applies to these samples too.
- **History, if the subscriber asks.** A `Subscribe` may ask for samples no older than
  `back_ms`, at most `count` of each field, and after a cursor (`after`, less the first
  `after_n` at exactly that time, from boot `boot`). What the ring still keeps of that is sent
  first, in the order it was published, each flagged `HISTORY`; one reader reads it and then
  what comes after, so nothing is lost or sent twice at the seam. It is picked before anything
  is sent: the newest `count` of each field, then the newest that fit the byte limit. The first
  is flagged `TRUNCATED` when something asked for may be missing: the ring went round past it,
  it was left out for room, or the cursor is from another boot of the board (`Opened.boot`,
  the first 64 bits of `/proc/sys/kernel/random/boot_id`), when it is sent as if there were no cursor. A
  subscription that asks for history is not also sent the newest first. The cursor is exact
  when the publisher's times do not go backwards.

## The WebSocket carrier

A browser cannot open a socket of its own. `orion-ws` lets it reach the comm core over a
WebSocket and speak the same frames as everyone else: each Orion frame is one binary message.
Nothing above the carrier knows the difference. A browser is a subscriber without a ring and a
publisher on behalf, like a program on another board.

- **No HTTP framework.** A WebSocket starts as one HTTP request. It is read and answered here:
  the upgrade and nothing else. An ordinary page request is answered `426`, anything that is
  not a request `400`.
- **One listener, several protocols.** A connection names the subprotocol it speaks; the comm
  core's is `orion.v1`. The listener hands each connection to whoever asked for its
  subprotocol, so another WebSocket protocol, as NT4 is, shares the port. A subprotocol nobody
  takes is `404`.
- **Who a browser is.** Nobody the comm core knows: anonymous. It may do what the policies let
  anyone do. With `ws.origins` set, a page from another origin is `403`, so that a page on
  another site cannot use a visitor's browser to reach the board. A connection that names no
  origin is not from a browser and is taken.
- **For a server with a port of its own.** `accept` upgrades a connection the caller
  accepted, with the server's order of subprotocols deciding; `connect_on` is the client's
  side, offering several. `WsRead::next` is a read that may be dropped half way and carries
  on, for a loop that also waits on timers and a queue; it holds the message itself, up to a
  length the caller gives. The NT4 crate (`crates/gateways/nt4`) is built on these.
- **A short queue in the kernel.** `ws.send_buffer` caps what the kernel holds for a
  connection. Left alone the kernel grows that to megabytes, which the board can no longer
  drop: `outbound.max_bytes` would only begin to count after seconds of video were already
  waiting. With the cap, a page on a slow link is behind by the cap and the outbound limit
  and no more.
- **Bounded.** The request must come within the hello time and fit 8 KiB. A message longer
  than the largest frame is refused by its length and not read. A client that does not mask,
  sends text where a frame belongs, or sends frames out of order is dropped.
- A message may come in pieces; pings are answered between them; a goodbye is answered.

## The NT4 gateway

Programs that speak NetworkTables 4 reach topics through `orion-nt4-gateway`, an NT4 server
inside the comm core (`crates/gateways/nt4-gateway`, on the NT4 crate `crates/gateways/nt4`).
It is off unless `nt4.listen` is set. `nt4.listen = ws` puts it on the WebSocket listener
(`ws.listen`) instead of a port of its own: connections that ask for an NT4 subprotocol go to
the gateway, the rest stay Orion's.

- **The mapping is configuration.** Each entry is `topic:field=type@name`: one field of one
  topic here, the NT4 type string that is announced, and the NT4 topic's name, which runs to
  the end of the entry. Nothing in the code knows what a name means.

  ```
  nt4.listen  = 0.0.0.0:5810
  nt4.publish = tank.level:litres=double@/Tank/level, drive.pose:pose=struct:Pose2d@/Drive/pose
  nt4.accept  = panel.setpoint:value=double@/Panel/setpoint
  ```

- **To NT4: latest value, at a period.** Every `nt4.period_ms` the gateway looks at each
  field in `nt4.publish` and, if it has a newer sample, sets the NT4 topic to it. NT4
  carries the latest value, so a sample replaced within a period is never sent. The gateway
  reads the ring like any other reader; a publisher pays nothing for it. The NT4 topic is
  announced with the field's first sample. Topics declared together are announced in whatever
  order their first samples are seen: the order is not defined, and a viewer should not rely on it.
- **Every value, when marked, as it is published.** A rule written with a leading `*`
  (`*cam.result:pose=double[]@/Cam/pose`) sends every sample of the field, in order, each
  stamped on the NT4 clock with the time it was measured, and not only the newest at each
  period. A sample goes when it is published, not at the period: the gateway holds a
  doorbell that the publishers of marked topics ring after a write, the same doorbell a
  subscriber gives, so it costs a publisher a fence and a read while the gateway is awake and
  one write when it sleeps; nothing is sent between nodes for it. The gateway is not a
  subscriber: no count anyone is told or sees has it, it keeps no topic or publisher, and it
  changes nothing of back-pressure. It turns its marked fields at most once a millisecond
  (`WAKE_FLOOR`), however many are due, and counts those turns as `woken`. The bound is 250
  samples a second for each field, with a burst of 25 after a pause. Over the bound older
  samples are skipped and counted, and the newest goes once the bound allows one; nothing
  waits for the period. A sample overwritten in its ring before the gateway reads it is
  counted as missed. Nothing after the turn holds a marked value back: the session sends
  what is queued at once, joining only frames already waiting. The period still turns the
  marked fields too, so a value goes even where no doorbell could be given. `orion nt4 show`
  says of each rule when it goes, `(each sample, as published)` or `(newest, every N ms)`,
  and counts the wakes as `woken`. On the
  NT4 side a marked value is never replaced by a newer one while the reader keeps up. Once
  half the connection's backlog waits, a marked topic falls back to its newest, so a slow
  reader is never dropped for it. Only a field that goes to NT4 can be marked.
- **Types.** `Bool` is `boolean`; `Int` is `int` (or `double`, `float`); `Float` is `double`
  or `float`; `Text` is `string` or `json`; `Bytes` and `Structured` are `raw` and every NT4
  type that is bytes (`struct:…`, `proto:…`); `FloatArray` is `double[]` or `float[]`;
  `IntArray` is `int[]`. A field mapped to a type it is not is never announced, and that is
  logged once. `boolean[]` and `string[]` have no like here.
- **A value that expires is withdrawn.** For a topic declared with an expiry, the NT4 topic
  is deleted once its newest sample has stood longer than the expiry, and announced again
  with the next sample: NT4 clients do not go on reading a value nobody stands behind. Age
  is counted from when the gateway read the sample. A topic without an expiry keeps its
  last value in NT4.
- **A client's value keeps the time the client gave it.** The server holds it and sends it on
  with that time, whatever it is: zero, or ahead of the server's clock. That is when the value
  was measured, and it is what ntcore's server does (2025.3.2). A value set on the board,
  through the mapping, is stamped with the server's clock when it is set.
- **From NT4.** For each topic named in `nt4.accept` the comm core declares a topic of its
  own, with one field for each mapped name, and publishes what NT4 clients write to those
  names. Programs here subscribe to it like any other topic. A value of another type than
  the mapping says, or longer than `nt4.max_payload`, is dropped and that is logged once.
  A topic cannot both go to NT4 and come from it, and an NT4 name is mapped once.

### As a client of a server somewhere else

Some machines run an NT4 server of their own that their programs talk to. A board beside one
joins it as one more client: `orion-nt4-client-gateway`, on when `nt4.server` is set.

```
nt4.server  = 10.0.0.2
nt4.name    = coprocessor
nt4.publish = tank.level:litres=double@/Tank/level
nt4.accept  = machine.state:enabled=boolean@/Machine/enabled
```

For a team number, set `nt4.server = team/6390` or use `team/6390` as the server in a
live update. Team numbers range from 1 to 25599. A literal host or address stays literal,
including `10.63.90.2`. A caller must preserve the team selector through to Orion.

On each connection attempt the client tries `10.63.90.2` and browses the local links for
`roboRIO-6390-FRC.local`, `robot.local` and `_networktables._tcp.local` together. Host
lookups use port 5810 by default. A service supplies its own port. The first successful
NT4 WebSocket upgrade wins. The client cancels the other attempts and repeats discovery
on reconnect. An mDNS answer is a candidate, with no proof of team ownership.

`orion nt4 show` reports the configured selector as `server` and the connected address as
`peer`. When sending a partial configuration change, keep the selector even when a peer
is connected. The optional `nt4` NTP source keeps the conventional team IP on port
123. Discovery selects an NT4 connection only.

The mapping and its rules are the same. `nt4.publish` fields are published on the server;
`nt4.accept` names topics of the server, whoever writes them there, and their values are
published here. The client reconnects on its own: what the board publishes is sent again,
each topic's last value with it, and the accepted topics are subscribed to again. Each topic
the board publishes there is announced as soon as the server is there, before its first
value. A value that expires is withdrawn, and the topic announced again with no value until
its next sample. `nt4.server` and `nt4.listen` together are refused: a board is a server or a
client of one.

- **The server's subscribers count here.** The gateway watches the server's own topic of who
  subscribes to each topic it publishes there (`$sub$<topic>`). While one of them has a
  subscription that takes values, the topic here it comes from has one more subscriber, and
  its publisher sees it in `Publisher::subscribers()`: a program can work only while
  something on the server watches. A subscription by a prefix of the topic counts, the empty
  prefix of a dashboard showing everything too; one for announcements only (`topicsonly`)
  does not. However many there are, the gateway is one subscriber. It counts within a second
  of a subscription coming or going, and none once the server is gone. A server that does
  not say who subscribes (the gateway's own server form) is taken as nobody subscribing. This
  is why each topic is announced before its first value, and again when its value expires: a
  server says who subscribes only to a topic that is announced.

### Changing the NT4 gateway live

`nt4.server`, `nt4.name`, `nt4.period_ms`, `nt4.max_payload`, `nt4.publish` and `nt4.accept` can
be changed live over a session without restarting the comm core: `Orion::set_nt4_config`,
`Orion::nt4_config`, `Orion::reset_nt4_config`, and `orion nt4 show | set | reset` (`Nt4ConfigSet`,
`Nt4ConfigAsk`, level 12).

- **Who may:** an operator granted `nt4.set`, and on the board root and the users `nt4.uids`
  lists. With security off, anyone. Anyone on the board or any operator may ask without a grant.
- **Kept** atomically in `<state.dir>/nt4.conf` and reloaded on start so changes survive a reboot.
  `reset` removes the file and restores the boot `orion.conf` settings.
- **Hot reload:** updating mappings on the same `nt4.server` (or in `nt4.listen` server mode)
  unpublishes removed NT4 topics, keeps those whose rule is unchanged announced as they were,
  updates subscriptions, and reuses unchanged `nt4.accept` shared-memory rings without disrupting subscribers or dropping the WebSocket connection.
  Changing `nt4.server` cleanly closes the old client session, clears any stale clock offset, and
  connects to the new server (also updating the `nt4` NTP source host if configured). Invalid
  mappings or colliding topic names are refused before mutating live state.
- **Counters:** the status has `sent`, `taken`, `expired` and `refused`, and for fields marked
  `*`, `skipped` (over the bound) and `missed` (written over in the ring before they were read):
  a link losing results shows there.

### Mapping fragments

A program on the board can hold NT4 rules of its own beside the board's mapping:
`Orion::set_nt4_fragment(owner, publish, accept)` (`Nt4Fragment`, answered `Nt4FragmentState`,
level 13).

- **Who may:** programs on the board only; with security on, root's and those of the users
  `nt4.uids` lists.
- **Beside, never instead:** the gateway maps the board's rules and every active fragment's after
  them, with the board's period and `max_payload`. A fragment never changes the board's mapping
  or another fragment. Two layers clash when they map the same NT4 name, take from NT4 into the
  same topic, or one sends a topic the other takes. A fragment that clashes is `refused` whole,
  the reason naming the first clash.
- **The board wins later:** a board mapping set live that clashes with a fragment is applied, and
  the fragment is `set aside`, its NT4 topics withdrawn. It is active again by itself once the
  clash is gone.
- **Held by its session:** sending the same `owner` again from the same session replaces it; no
  rules removes it; a name another session holds is refused. When the session ends the fragment
  goes. Nothing keeps it: the comm core starts with none, and a program sends its fragment again
  each time it connects.
- **The board's topics stay:** a fragment coming, changing or going announces and withdraws only
  its own fields. `orion nt4 show` and `Nt4ConfigState` list the board's rules and, apart, each
  fragment with its state and rule counts.

**The server's clock is a shared base.** NT4 gives each client the server's clock, in
microseconds, and every value a time on it. That clock is not a date: on a controller it
counts from when the controller started. It is what two boards and the controller can compare
times on, with no date anywhere.

- **Each value the gateway publishes carries the time of its sample** on that clock: when it
  was measured here, not when the gateway sent it on. A sample whose time is not on this
  board's sample clock (ahead of now, or over a minute before it: a program that counts its
  own) is stamped as it is sent.
- **Each value taken from NT4 keeps the time it was set there:** a value an NT4 client writes
  (server form) or the server sets (client form) is published here as sampled when it was set,
  its NT4 time read on this board's sample clock. A time ahead of now or over a minute before it
  (a writer that does not stamp, or counts its own), or any time while the client form does not
  know the server's clock yet, is taken as when the value was taken.
- **The client form asks for what it accepts within 5 ms:** it subscribes with a `periodic` of
  5 ms. With none, a server sends a subscription's values every 100 ms (NT4's default), so a
  value set there reached the board up to 100 ms later: against the robot library's 2026 desktop
  ntcore, set to read on the board went from p50 93 ms to 4 to 10 ms. Its 2027 ntcore sends at
  its own flush whatever the `periodic` (p50 2 to 3 ms either way).
- **A check against the robot library's own server:** `crates/testing/nt4-reference` builds
  its 2027 ntcore (2027.0.0-alpha-8, pinned by sha256) into a small NT4 server driven by lines on stdin, and
  `nt4-reference-check` runs the client form against it: the four types the robot library
  uses both ways, `*` at 120 a second stamped on the server's clock, the server restarting, and
  a fragment set and withdrawn; and the server form with the same ntcore as its client,
  each on a connection of its own, subscribed in each way clients subscribe: by prefix; to
  everything (the empty prefix); to announcements only under a prefix beside one topic's
  values, with no value sent to the rest; several subscriptions at once, each kept going;
  and a topic unsubscribed and subscribed again, its values back on the period. It is run
  by hand; the gate does not fetch ntcore.
- **A subscriber's uid may be negative:** NT4 says only that it is an integer, and ntcore
  gives a subscriber to many topics (by prefix, as its dashboards subscribe) a negative one.
  The server form takes any 32-bit uid, signed or not.
- **A dashboard in a browser connects as it does to a robot.** Two things ntcore's own client
  does not need, and a page does, are served on the server form's own port:
  - A request that asks for no upgrade is answered `200 OK`, empty, open to any page
    (`Access-Control-Allow-Origin: *`), as ntcore answers it. AdvantageScope asks it first
    to see that the server is up, and connects only then.
  - A v4.1 client's second connection, `rtt.networktables.first.wpi.edu`, carries clock
    pings alone: each `-1` frame is answered with the server's time, and it is no client of
    the server's. A page cannot see WebSocket pings, so a dashboard keeps its connection
    alive and its clock in step this way. AdvantageScope and Elastic both open it.

  `nt4-reference-check dashboard advantagescope DIR` runs AdvantageScope's own NT4 client,
  unmodified and pinned by hash (`dashboards/advantagescope.sh` fetches it and prints DIR),
  under node, as its own data source subscribes: it sees the topic tree, a view of a field
  marked `*` gets every value at 120 a second in order with its time, and a view closed and
  opened again gets its values again. Run by hand, as the reference is; the two answers
  above are tested in the gate (`orion-nt4`, `dashboards`). Elastic's client needs Flutter,
  and is checked by hand with the app in a board session
  (`crates/testing/nt4-reference/dashboards/elastic.md`).
- **Publish to robot program, timed:** `nt4-reference-check latency` runs the reference as the
  server a board joins (`--listen ADDR PORT`) or as a client of a board that serves
  (`--client HOST PORT`), and says for each topic how long its values took from their sample
  time to ntcore's listener, at p50, p90 and p99. `orion topic publish ... --rate HZ --hold MS`
  on the board is a steady source.
- **The offset is said in `orion.time`:** `nt4_offset_us`, the server's clock less this board's
  sample clock (`CLOCK_MONOTONIC`), and `nt4_rtt_us`, the round trip it was measured with. A
  program adds `nt4_offset_us` to a sample time here, in microseconds, and has the time on the
  server's clock. It is said again when the estimate moves by 250 µs or more. While the server
  is lost both are said with no bytes: a reader takes a value that is not 8 bytes as none.
  They are there only where `orion.time` is: with `time.sync` on.
- **Microseconds**, as NT4 4.1 says and as released ntcore counts (2024.3.2, 2025.3.2). The
  unreleased ntcore counts nanoseconds; a server built from it would need this looked at again.

A topic that comes from NT4 holds state, not a stream: a program that subscribes after the
value was published reads it with `latest`.

## Topics of other nodes

A program subscribes to `<node>/<topic>` exactly as to a topic of its own board: it is handed
a ring and reads it. The ring is a local copy, and `orion-topic-peers` fills it.

- **Only while someone asks.** When the first program here subscribes to a topic of another
  node, this comm core connects to that node's comm core and subscribes there, as any
  subscriber without a ring does. More programs asking for the same topic share that one
  subscription. When the last one leaves, it unsubscribes; when nothing of a node is asked
  for, the connection to it is closed.
- **A local copy of the ring.** The other node sends the topic's declaration, then each
  sample. The declaration makes a ring of the same shape here and the waiting subscribers
  are handed it. Each sample is written into it and sleeping subscribers are rung. From there
  on they are same-board subscribers, with history and "the value at or before".
- **Before the topic exists** a subscriber waits, as it would on its own board, and is handed
  the ring when someone on the other node declares the topic.
- **Sample times in this board's time.** A sample's time is on its publisher's monotonic
  clock. The link compares the two monotonic clocks when it connects and every second, and
  adds this clock less that one to each sample's time. A comparison is a burst of eight
  `TimeRequest`s, one at a time, each sent when the last is answered. Of the eight it keeps
  the one with the least delay (the round trip less the time the other side held it): a
  probe held up anywhere took longer, and what it was held on one way and not the other is
  what its offset is wrong by. Nothing is rounded away: every comparison moves the times,
  however small the difference.
- **How sure, as a topic.** Each comparison is published on `orion.peers.clock`: `node`, the
  other board; `offset_ns`, what is added to its sample times; `delay_ns`, the kept probe's
  delay, so that the offset is wrong by at most half of it; `spread_ns`, the burst's largest
  offset less its smallest, how unsteady the path was; and `probes`, how many were answered.
  The fields of one comparison share a sample time, on this board's clock. Something lining
  up frames of two boards reads it beside them.
- **The other board answers for its clock** whether or not it runs time sync: a comm core
  without `time.sync` or `time.serve` still answers `TimeRequest`.
- **A link that breaks** (including half-open silence past the negotiated idle timeout) tells the
  subscribers here that the publisher is gone and keeps their rings, then tries again every 200 ms
  for as long as someone asks. Peer addresses are resolved from static `peer.nodes` entries as well
  as live discovered enrolled peers. When it is back and
  the declaration is the same, they are told the topic is live again and go on in the ring
  they have. The same happens when only the publisher on the other node goes and comes back.
- **What is sent, and what is dropped for a slow link**, is the other node's outbound part's
  business. To it, this comm core is one more subscriber without a ring.
- **Where a node is** comes from `peer.nodes`, `name=address:port` for each; the key it must
  hold is the one it is pinned to in the trust store, if it is. A node nobody knows the place
  of leaves its subscribers waiting.

## Buffer topics in the broker

`crates/comm/broker-buffers` (`orion-broker-buffers`). A frame topic is an ordinary topic whose
entries name buffers (`docs/ring.md`). Set-up adds the buffers and the hold marks:

1. The publisher declares the topic and offers its pool once (`BufferOffer`: the pool page and the
   buffers' descriptors). The broker keeps the offer.
2. A subscriber subscribes with its doorbell and its page of hold marks attached. It is sent the
   ring as for any topic.
3. The broker gives the subscriber a reader slot and sends its marks page to the publisher
   (`Holds`).
4. The publisher adds the page to its table and answers `Holds`.
5. Only then is the subscriber told its slot and handed the pool.

So a subscriber never reads a frame the publisher is not yet protecting. A subscriber that sends no
marks holds nothing and is handed the pool at once.

- A subscriber that comes late gets the current pool. One that comes before the camera gets it
  when it is offered.
- A replaced pool is a new offer with a higher generation, handed to every subscriber. An older
  generation is refused.
- A subscriber that leaves is taken out of the publisher's table (`Holds`, not present).
- Only a topic's publisher may offer its pool.
- An offer may keep reader slots back (`reader_slots`, a bit for each of the 64; zero for none
  kept): a publisher that serves readers of its own, outside Orion, keeps their slots. A
  subscriber already in a slot the offer keeps back is moved: the publisher is told the old slot
  is gone and given its marks under a new one. One with no slot left is warned about and gets no
  pool.
- A publisher may bring its own ring to a declaration: the broker checks it against the
  declaration and uses it, as it does for a publisher coming back after a restart.

The broker maps no buffer and sees no frame. A comm core that restarts interrupts no frames: the
ring, the pool and the marks belong to the publisher and its subscribers, who offer the same things
again when they reconnect.

## Keys, enrollment, operators

`crates/comm/keys` (`orion-keys`). Who is trusted.

| | What it is | Where it is kept |
| --- | --- | --- |
| The node's identity | An ed25519 key, made on the first start | `<keys.dir>/node-identity.ed25519`, 32 bytes, owner and group |
| Peers | Other nodes, each pinned to one key | `<keys.dir>/trust` |
| Operators | People's tools: a key, and what it may do | `<keys.dir>/trust` |
| Revoked keys | Never trusted again | `<keys.dir>/trust` |

`trust` is text, one entry per line, written beside and renamed over. Lines this build does not
know are kept, so an older node never destroys what a newer one stored. A key or store that is
there but unreadable stops the start; it is never replaced, because that would change who the board
is.

**A connection is known by its key**, not by what it says: the peer pinned to that key, else an
operator, and nobody at all if the key is revoked.

**What an operator may do** is its grants: read, a list of actions (`name`, `prefix*`, `*`), or
everything. The one check asks the trust store for every operator request. An operator trusted
with everything may also write and log in. The grant `login` lets an operator log in and open
a shell over a session as any account; `shell:ACCOUNT` (`shell:svc-*`) a shell as those
accounts only. An operator refused for want of a grant is told which: `denied: needs the grant
clock.set` (`read` for a read, `*` for a write, `login or shell:ACCOUNT` for a shell).

**How a key becomes trusted:**

| How | Result |
| --- | --- |
| An administrator on the board enrolls it (`OperatorEnroll` from root on the local socket) | Enrolled, whatever it was before |
| Someone on the board enrolls it with `everything`: root, or any program on the board's socket while the switch is off | Enrolled, with everything, whatever it was before |
| An operator proves it knows `enrollment.key` (a MAC over the node's name and its own key) | Enrolled |
| An operator asks with no proof | Pending, for an administrator |
| A flash leaves its key in `operator.seed` in `keys.dir` | Enrolled, with everything |
| A node proves it knows `enrollment.key` (the three-step handshake) | Pinned as a peer |

The handshake is dev's: each side proves it knows the key with a MAC and that it holds its identity
with a signature, both bound to the role, both names, both keys and two fresh nonces. The key never
crosses the wire. A handshake is used up by its first confirm, right or wrong.

**At most 32 wait.** With 32 operators pending, a new one that asks with no proof is refused
`busy`, with words saying to ask again once one of them is approved or refused. Nobody waiting
is dropped to make room, and one already waiting may ask again.

**A flash seeds one operator.** So that a fresh board with security on is reached with no step
at its console, whatever writes the board's image may leave one key, the flashing computer's, in
`operator.seed` beside the trust store: a line of 64 hex digits (`#` lines aside). The comm core
enrolls it with everything when it opens the trust store, then removes the file: it is not a
standing grant. A seed that is not one key stops the start, naming the file and what is wrong,
and is left there.

**A refused operator stays refused.** A revoked key, or a pending one that was turned down, is not
enrolled again by asking or by proof. Only an administrator brings it back. A peer's name stays
pinned to its first key: another key under the same name is refused.

**With security off** none of this is consulted. The check admits everyone, a tool with no key is
answered as an operator that may do everything, and nothing is recorded, with one exception:
root on the board's own socket enrolls an operator just as with security on, and is answered
with what it was recorded as. It is how someone can get in once the switch is turned on. It is
given `operators.read` and `operators.actions`, and no more: with the defaults it may read, and
may not log in, run an action or send a file. A flash's seed (above) is enrolled with
everything.

**Letting the person in before the switch turns on.** `OperatorEnroll` with `everything` enrolls
the key with everything, as a seed: read, every action, write and log in, whatever it was before
(`Orion::enroll_with_everything`, `orion operator enroll KEY --as NAME --everything`). Root may
ask it at any time. While the switch is off any program on the board's own socket may too,
whatever its account: with the switch off it could log in as root over SSH anyway, so this gives
it nothing it did not have, and it is how whoever turns the switch on, not running as root, enrols
the person first. An operator, a tool on the network and, with the switch on, a program that is
not root or is an app ("Apps", above) are refused `denied`, with words. The precheck (below) then
finds an enrolled operator.

Settings: `cluster` (`default`), `enrollment.key` (none: only an administrator enrolls),
`operators.read` (`true`), `operators.actions` (none).

### Before the security switch turns: the precheck

The board's security switch is its record, `/etc/board/security` (`docs/settings.md`). Before
the device library turns it, it asks every part of the board what it has against the turn, and
turns it only if none says anything. Orion's part is `SECURITY_PRECHECK` (`0xB0`, level 5) with
the state it would go to, answered `SECURITY_PRECHECKED` (`0xB1`) with lines in the words of the
device library's `system.security-precondition/1`: `missing: <reason>` or `busy: <reason>`, and
no line when nothing is against it. The device library's bridge asks it from
`precondition(on, into)`, and takes no answer within its call deadline as
`missing: it did not answer`.

| Turned to | Orion says |
| --- | --- |
| On | `missing: orion: nobody but root could get in once it is on: ...` unless one of these exists: an enrolled operator (not pending, not revoked), a key in the recovery keys file, or `enrollment.key`. In recovery the trust store is not opened, so only the recovery keys file counts. |
| Off | Nothing. Whether a turn-off is authorized is the writer's to check. |

Orion is never `busy`: it installs and tries nothing a turn would cut short. Asking changes
nothing. It is a read (`What::Read("security")`) for programs on the board and operators granted
read. Both the running comm core and recovery answer it.

## The SSH way in

`crates/comm/ssh` (`orion-ssh`). The comm core answers SSH itself, on `ssh.listen`; a person's
ordinary `ssh` connects to it. It is off unless `ssh.listen` or `ssh.interface` is set.
`ssh.interface` keeps it to network interfaces whatever their addresses (`SO_BINDTODEVICE`), a
list (`usb0, eth0`) with one listener kept to each, on `ssh.listen`'s port (22 if not set). Each
follows its interface as the network way in's do (see "Where it listens"), looking every second:
one that is not
there yet, such as a USB gadget's network that comes up after the comm core, is waited for and
said once, by its name, without holding up the others, and one that goes or is made again is
listened on again once it is there. Recovery keeps to the same interfaces when the settings
were read.

- **Logins go through the one check.** The client proves it holds a key. The trust store says
  whose key it is, and the check decides whether that operator may log in: an operator
  trusted with everything may. With security off anyone is let in, with a key or without, as
  everywhere else. There are no passwords and no `authorized_keys`: an operator's key is its
  SSH key, and the trust store is the one place that says who may do what.
- **A shell as the user who logged in.** The name the client gives is an account of the
  board's, read from `/etc/passwd` and `/etc/group`. Each session runs in a helper process:
  the comm core's own program started again with `ssh-session` (or `ssh.helper`). The helper
  takes the terminal as its own, becomes the account with all its groups, checks that it has
  and that it cannot go back, and then becomes the account's shell. The comm core does not
  start it: the login helper does (below), and a comm core with none (`login.helper` unset)
  can let in any account only if it runs as root, and otherwise only the account it runs as.
- **A connection turned away is told why.** When the login helper refuses a connection's
  child (the SSH way in is off), when none can be started, or when as many connections as
  `ssh.max_connections` allows already are, the comm core sends the client its
  identification line and one DISCONNECT, the plain packet that goes before any key
  exchange, with code 7 and "the SSH way in is off", 11 and "the board cannot take this
  connection now", or 12 and "too many connections". It reads nothing the client sent. It
  keeps the connection until the client goes, for up to 2 s and for 16 connections at once,
  seen without reading: closed with the client's bytes unread, the kernel resets it, and a
  client still writing sees the reset and not the reason. OpenSSH says `Received disconnect
  ...: 7: the SSH way in is off` and ends.
- **What a session is.** A login shell or a command, on a terminal if the client asks for
  one, with its window size, input, output, errors apart, exit code, and the signal that
  ended it as a shell would report it. Its environment is `HOME`, `USER`, `LOGNAME`, `SHELL`,
  `PATH`, `TERM` and `SSH_CONNECTION` and nothing the client sends. When the client goes,
  the session is ended.
- **sftp and scp.** `crates/comm/ssh-sftp` (`orion-ssh-sftp`) is the `sftp` subsystem, which
  both `sftp` and `scp` speak. It is a helper process too: the session helper becomes the
  user and then starts the comm core's program with `ssh-sftp`, which serves that one client
  on its input and output. Every file is opened, made, renamed and removed by a process that
  is the user, so what the user may not do the kernel refuses, and a fault ends one transfer.
  A board built without feature `ssh-sftp` refuses the subsystem.
- **Connections from the board.** `crates/comm/ssh-forward` (`orion-ssh-forward`). Someone
  who is logged in may ask for a connection from the board to a service the board reaches,
  on the board or on a network only it is on: `ssh -L` and `ssh -W`. The board connects,
  giving up after ten seconds, and carries the bytes on a channel until either end closes.
  Whoever may log in may reach what the board reaches, as from a shell. `ssh.forward = false`
  refuses them. Nothing listens on the board for anyone: there is no `-R`.
- **Read without rights.** `crates/comm/ssh-sandbox` (`orion-ssh-sandbox`), on unless
  `ssh.sandbox = false`. Each connection gets a child process, the comm core's program
  started with `ssh-connection`, and the child reads everything the client sends. Before it
  reads a byte it becomes `ssh.sandbox_user` (`nobody`) with no groups, checks it cannot go
  back, and gives up gaining rights by any means. It has no trust store. What needs rights
  it asks the comm core for on a socket: whether a key may log in, a session, a connection
  from the board. The comm core decides with the check, answers a session or a connection
  only after it has itself let that connection log in, lets a connection log in once, and
  holds it to the login time. A child that crashes or is taken over ends one connection:
  its sessions are ended with it and nothing else notices. The child does hold the host
  key; taking one over lets someone pretend to be the board to a client, not get in.
- **Small before the login.** One family of key exchange (`mlkem768x25519-sha256`,
  `curve25519-sha256`), two ciphers (`chacha20-poly1305`, `aes256-gcm`), public keys only.
  At most `ssh.max_unauthenticated` connections may be waiting to log in, and each has
  `ssh.login_ms`. A refusal takes half a second.
- **Always a key.** The host key is ed25519, in OpenSSH's format, at `ssh.host_key`
  (`<state.dir>/ssh_host_ed25519_key`), made on the first start. A file there that is not a
  key is moved aside (`.corrupt-<time>`) and another made, and that is logged: clients will
  see the key change. A key that cannot be written is used for the run. Nothing about the
  disk closes the way in.

## Recovery

`crates/comm/recovery` (`orion-recovery`). A board is repaired by logging in to it, so a comm
core that cannot start as it was told to does not end: it opens the recovery way in and stays
up (`run_or_recover`). That happens when the settings cannot be read, and when the comm core
cannot start as they say: a state directory that cannot be made or written to (tried before
anything is kept in it), or one on the root file system with `state.require_mount` on, a trust store
or identity that cannot be read, settings for a part that cannot work (an NT4 mapping onto a
topic that is taken, `nt4.listen = ws` with no `ws.listen`). A way in whose address cannot be
listened on yet is not among them: the network, WebSocket, SSH and NT4 ways in each try again
(see the network carrier).

- **Nothing from the state directory.** Who may log in is `recovery.keys`
  (`/etc/orion/recovery_keys`): OpenSSH public keys, one a line, in the image. It is read
  again every couple of seconds, so a key written from the console works without a restart.
  A line that is not a plain ed25519 key lets nobody in. The trust store is not opened.
- **Nothing from a config that could not be read.** Then nothing in it is believed: the
  addresses are port 22 and then 2222, the keys file is the usual one. If the settings were
  read, their SSH address is tried first.
- **The switch is the board's record, in recovery too.** A broken settings file decides
  nothing: `/etc/board/security` is read as it always is. A board whose record says off is as
  open in recovery as it always is, so it can be fixed over the network; a record that is
  damaged or cannot be read is on.
- **Never wider.** With security on and no recovery keys, nobody gets in, and that is logged.
  Settings that were read and name `ssh.interface` keep every address recovery tries to those
  interfaces, one listener kept to each.
- **Nothing written.** The host key is the board's if it can be read, and one for the run if
  not. A session needs no home directory, and an account whose shell is gone gets `/bin/sh`.
  If the account files themselves are gone and the comm core is root, or has a login helper,
  `root` is still let in.
- **Never backed off.** If no address can be listened on, each is tried again every second,
  for ever, at the same pace.
- **To the service manager** recovery is a comm core that is up, with `recovery: <why>` as
  its status: it is not restarted into the same failure and it is not given up on.

sftp and scp work in recovery, so a log can be copied off a broken board and a fixed file
copied on.

**Orion's own protocol in recovery.** Recovery also serves the board's socket and its USB
links, with the hello document only, saying `recovery` and why: a tool that finds the board
on its socket or over a USB cable is told what is wrong without logging in. The node's key
there is one made for the run (nothing is read from the state directory), so a tool that
pinned the board's key is told it is another.

- **The ways in of the last good start.** Every start that gets as far as serving writes
  `last-good.carriers` to the state directory: its socket, USB links, SSH address and
  interface and recovery addresses, in the settings' own words, nothing secret. When the
  settings cannot be read, recovery opens those ways in from it (`ORION_RECOVERY_LAST_GOOD`
  names another place), with the switch the record says, and says so in its reason. A broken settings file is
  the likeliest reason for recovery, and the board is still reached the way it was before.
- **With neither,** recovery serves `/run/orion/orion.sock`, and makes a USB link for any
  name root hands a handle over for: the program that sets up the gadget needs no list.
- A comm core whose start failed part way stops what it had started before recovery opens,
  so recovery in the same process gets the board's socket.
- **The files the settings name** (`offers.file`) are offered in recovery too, if the
  settings were read: a board in recovery still hands over its kernel log.
- **The comm core's own files** are offered in recovery too, with the hello document: `orion/state`
  says `recovery` and why, `orion/log` holds what led to it, and `orion/settings` what was set
  (see files from a board). `orion file fetch orion/log log.txt` over the socket or a USB cable
  needs no login.

## A shell over the session

`crates/comm/shell` (`orion-shell`). What SSH gives a person, a tool gets on whatever its
session reaches the board by: the socket, the network, a USB link. `Orion::shell(account,
command, terminal)` in the client (feature `shell`) opens one; it is on unless `shell = off`.

- **The same helper as an SSH login.** The shell is started by the SSH session helper
  (`ssh.helper`, or the comm core's own program), which becomes the account and then its
  shell or the command. Becoming the account never happens in the comm core's process. With
  SSH off the helper is still there for the shell.
- **Who.** The check decides, as `shell` of the account: with security on, root and programs
  on the board, and operators granted `login` or `shell:ACCOUNT` (a pattern, as with actions).
  A program on the board is let in as its own account only, or as any if it is root: nobody
  on the board becomes someone else through Orion. With security off, anyone.
- **Under credit, both ways.** Output goes out only as far as the caller's window (64 KiB
  unless it asks for more, at most 1 MiB), and the caller gives credit back as it reads; input
  is the same the other way, and input past the board's window ends the shell. A shell that
  prints faster than it is read waits, so it never fills the session: the session's other
  calls and topics go on beside it.
- **A command or a login shell,** on a terminal with a size if asked for, resized later;
  output and errors apart; end of input; the exit code after the last output (255 if there
  was none). At most 8 shells a session. Closing the shell, or the session ending, ends it.
- **In recovery too,** over the socket and USB links recovery serves, with recovery's helper.
  A board without the feature, or with `shell = off`, refuses the open (`Unsupported`)
  instead of leaving it unanswered.

The kinds are `0x80` to `0x87` (`docs/wire.md`).

## The login helper

`orion login-helper` (feature `login-helper`, on in `orion`) is the one process that becomes
other users, so the comm core never has to be root. The comm core decides who logs in as it
always has, and then asks the helper, on a socket (`login.helper`), to start what it let in:
a session for an SSH login, a shell over an Orion session, or an SSH connection's child.

- **It decides again.** For each question it reads the security switch and the trust store as
  they are then (the store read only: nothing is made or written), and runs the same check
  the comm core ran. An SSH login is let in only if the key may log in as that account; a
  shell only if the principal the comm core names may have a shell as that account
  (`orion_ssh::SHELL`). What it refuses it says why, and the comm core passes that on. So a
  comm core that is taken over can ask for anything, and gets only what the check would give
  the principals it names: it can name principals, not forge keys, since an SSH login is the
  key the client proved it holds.
- **It answers one user.** Only `login.comm_user` (by the kernel's word on the socket, not
  the asker's) may ask; anyone else is refused before what they asked is read.
- **A connection's child is fixed.** The question names no account: the child is
  `ssh.sandbox_user`, from the helper's own settings, and a sandbox user that is root is
  refused.
- **Recovery.** A comm core in recovery says so, and the helper decides with the recovery
  keys. Settings the helper cannot read it reads as recovery does, from the last good start's
  record or not at all, and then answers nothing but recovery: a board whose settings are
  broken still lets in whoever the recovery keys name, through the helper.
- **It goes when idle.** The system starts it on the first question (`orion-login.socket`)
  and it exits once no session it started runs and nothing has been asked for
  `login.idle_ms`. A session's end comes back to the comm core through the helper, which
  counts it.

- **What each session holds.** A login as root is all of root: recovery, slot work and
  bring-up need it, so the helper's unit sets no bounding set, which a login would keep. A
  login as anyone else holds no capability. A connection's child, started as root with the
  account it is to become named by the helper, empties its bounding set, becomes that account
  and sets no-new-privileges, all before it reads a byte: it holds nothing and never can.

Whether a root login is bounded when the security switch is on (each login in a unit of its
own, as the system's login manager does, and on boards without systemd) is decided with what
the switch on means for root logins, not here.

`packaging/README.md` has the units: the comm core as `orion-comm` with only `CAP_SYS_TIME`
and `CAP_NET_BIND_SERVICE`, the helper as root.

## The helper programs

The comm core starts helper programs: a session that becomes the user (`ssh-session`), the
sftp subsystem (`ssh-sftp`), the child that reads an SSH connection (`ssh-connection`), a
command a configured file is made from, as `offers.user` (`offers-command`). Each
is the comm core's own program started again with that word. `orion_comm_app::helper` is where
those words are known: a binary that holds the comm core calls it first thing and exits with
what it returns, if it returns anything. `orion-comm-helper` is a program that is only that,
for images that keep the helpers apart (`ssh.helper`).

## One binary: `orion`

`crates/bins/orion` builds `orion`, the file a board installs. The comm core, node logic and
the command line are its modes, so the two services are two runs of one file and the board
holds one copy of the code they share.

```
orion comm [settings file]     the comm core
orion node [settings file]     node logic
orion login-helper [settings]  the login helper
orion [ctl] <concept> <verb>   the command line (docs/client.md)
```

- Both services read the same file (`/etc/orion/orion.conf` unless one is named) and the
  environment. A key that neither reads is logged by both; one that only the other reads is
  not.
- `orion node show`, `peers`, `time`, `sync` and `forgive` are the command line's. Anything that is not a mode
  is the command line too, so `orion topic read imu` needs no `ctl`.
- Linked as `orionctl`, `orion-comm` or `orion-node`, it is that mode.
- The comm core here is the whole one, recovery included, and the file is its helper programs.
  It serves serial and CAN links (`links.serial`, `links.can`) as well as its default features.
- Node logic needs to be let in: run it as root, or name its user in `socket.node_uids`.

## The comm core alone: `orion-recovery`

`crates/bins/orion-recovery` builds `orion-recovery`: the comm core as one file, for an
initramfs, a flasher image, or any board that needs only the way in. It is the comm core with
the network carrier, SSH with sftp, forwarding and the sandbox, and recovery; nothing of node
logic. Built for a board (`aarch64-unknown-linux-musl`, profile `service`) it is linked
statically: the image needs this file and a shell.

```
orion-recovery [settings file]
```

- Settings come from the file (`/etc/orion/orion.conf`) and the environment. With no file
  there it listens for SSH on port 22 and is otherwise a comm core with nothing set.
- It ends in recovery instead of ending, as above. `ORION_RECOVERY_KEYS` and
  `ORION_RECOVERY_LISTEN` name the keys file and the addresses for that, and hold even when
  the file is what is broken.
- It is its own helper programs.
- It logs to standard error, one line an event; `ORION_LOG` says how much (`info`).

**Size gate.** `scripts/size-gate.sh`, part of the gate, builds it as it ships and fails if
it has grown past a limit set a small margin (20-30 KB) above its last measured size:
2,733,120 bytes for an aarch64 board, static, at C31. A change that needs the bytes cuts what
it can first, then raises the limit in the same commit and says why.

## The network carrier

`crates/comm/tcp` (`orion-tcp`). `orion+tcp`: how nodes reach each other and how people's tools
reach a node. The same frames as every carrier, with a length in front.

**A signed session**, with security on:

```text
C -> S  "ORTC" mode version                      mode 0: plain, 1: signed
S -> C  status                                   0: go on, 1: this node needs a signed session
C -> S  eph_C nonce_C key_C                      32 bytes each
S -> C  eph_S nonce_S key_S sig_S
C -> S  sig_C
S -> C  status                                   0: accepted, 2: this key is not welcome
```

Each side signs both sides' fresh values with its identity key, so a handshake cannot be played
back. The ephemeral exchange gives the two a secret, and every frame after carries a 16-byte MAC
under it, over the frame and its place in the order. A frame changed, added, dropped or reordered
in flight fails, and the session ends. The session is not encrypted: it can be read, and it cannot
be forged.

- The server knows the other end by the key it proved: the peer pinned to that key, else an
  operator (granted whatever the trust store says, which for a new key is nothing). A revoked key
  does not get past the handshake.
- A client that knows which key to expect refuses any other, so a node cannot be impersonated to
  its peers.
- Each handshake is its own task with its own deadline (`comm.hello_ms`). A connection that says
  nothing, or something else, holds up nobody.

**Where it listens.** `peer.listen` is the address. `peer.interface` keeps it to network
interfaces (`SO_BINDTODEVICE`), as `ssh.interface` does for SSH: a list (`usb0, eth0`), with one
listener kept to each at `peer.listen`, and a connection that arrives on any other is not taken.
An interface is followed by its name, not its address: with `peer.listen = 0.0.0.0:9200` a
listener kept to `eth0` takes connections at whatever address `eth0` has, a DHCP lease that
comes late or changes, or a link-local fallback, with nothing to listen on again.

- **One not there yet.** A way in that cannot open (an interface not up yet, such as a USB
  gadget's network that comes up after the comm core, an address the board does not have yet, a
  port another program still holds) does not stop the comm core, nor the other interfaces'
  listeners: everything else starts, the reason is logged once at warn with the address and the
  interface's name, and the listener is tried again every 5 seconds, then every 10, until it
  opens, which is logged too. One that never comes holds up nothing. Only the comm core itself
  failing to start means recovery.
- **One made again.** The kernel keeps a socket to an interface by its index, not its name. An
  interface taken away and made again under the same name (a USB gadget's network when the
  gadget is rebuilt) has a new index, and a socket kept to the old one takes nothing from it and
  says nothing. So each listener looks every 5 seconds whether its interface's name still has
  the index it was kept to; when it has another, or none, it says so at warn, by the name, and
  listens again as above, with no restart.
- **Said.** Each listener logs at info when it opens, at start and each time again:
  `network: eth0: open on 0.0.0.0:9200` (`network: open on …` with no `peer.interface`). And
  `orion/state` has a line for each, saying what it is doing as the file is made:
  `network: eth0 open on 0.0.0.0:9200`, `network: usb0 waiting (<why it cannot open>)`, or
  `network: usb0 waiting (the interface went, or was made again)`. That file is held for 60
  seconds, as above.
- **IPv6 beside it.** At `0.0.0.0`, each listener has a second one beside it at `[::]`, the
  same port and the same interface, with `IPV6_V6ONLY` so the two do not clash. A host that
  hears the board only at its link-local address (a direct cable with no DHCP and IPv4
  link-local off) reaches it there: `orion+tcp://[fe80::2%eth0]:9200`. Each has its own line in
  `orion/state` (`network: eth0 open on [::]:9200`). A machine with no IPv6 at all
  (`EAFNOSUPPORT`) has the IPv4 one alone, and logs so. Any other address is listened on as it
  was given, alone. SSH and the clock (`time.serve`) do the same.
- **Discovery** announces `peer.listen` as it was given, whatever the interfaces: with
  `0.0.0.0` that is no address a peer can use. Announcing each interface's own address is not
  done.

The WebSocket (`ws.listen`), SSH (`ssh.listen`) and NT4 (`nt4.listen`) ways in do the same, each
on its own: the address taken or not on the board yet, a port that needs a capability, or the
interface not there yet. An error that waiting does not clear (settings that cannot work, an
NT4 mapping onto a topic that is taken) still stops the start, and means recovery. The
WebSocket way in takes its subprotocols (NT4 on the WebSocket) from the start, and serves them
once it opens. `CommCore::ssh_addr()` and `CommCore::nt4()` are `None` for a way in that did not
open at start.

**With security off** a plain session is accepted: no keys, no MAC, and the other end is nobody in
particular. A node with security on refuses a plain session and says so, so a tool can report "this
node needs a key".

**One connection each way.** A node dials each peer and keeps that connection for its own requests;
the peer dials back for its own. The dialer connects, hands the connection over, and connects again
when it ends: every 250 ms for as long as the program runs, never slower however long the peer has
been gone. Its state (running, retrying, failures) is reported on every change.

Descriptors do not cross a network. A subscriber over this carrier is answered
`shared_memory: false`.

**Passed through.** A board plugged into a controller's USB is on a link of the controller's
own: a computer plugged into the same controller has no route to it, and nothing is configured
for one. The controller hears the board (mDNS, "The boards heard"), and passes a connection on
to it when asked by the name it lists it by:

```text
C -> S  "ORTC" 2 version
S -> C  status                                   0: go on, 2: refused, then why
C -> S  len name                                 the board, 1 to 63 bytes
S -> C  status                                   0: connected to it, 2: refused, then why
  (every byte after goes to and from that board as it is; the handshake above begins again,
   with the board)
why   = len text
```

- **Only to boards it hears.** The name is looked up among the boards in `orion/boards`, by the
  name listed, and dialled at the addresses heard and the port announced, IPv4 first. Never an
  address the caller names: a controller is not a proxy to anywhere.
- **End to end.** The session is the board's: a signed one proves the board's key to the
  computer, and its MACs are under a secret the controller does not have. The board's keys say
  what the computer may do; the controller has no say, and can read only what it could read on
  the wire anyway (sessions are not encrypted). A client that expects the board's key refuses
  any other, whoever passes it on.
- **Security off only, for now.** A controller with security on refuses (`this node passes
  nothing through: security is on`): it would pass for a caller it has not checked. Passing
  for a checked operator under a grant is not built.
- **Bounded.** The controller shares 32 slots across all its listeners, including pending
  handshakes. It refuses further requests while all slots are in use. The board is dialled within
  the handshake's time (`comm.hello_ms`). Once connected the pair lasts as long as either end:
  when one closes, both are closed. One that fails ends only itself.
- **The client.** `orion+tcp://controller[:port]/<board>[#board-key]` (`Address::Through`);
  `HeardBoard::through(&address_of_the_controller)` makes it from the controller's list. A
  refusal is `ClientError::Refused` with the controller's words. It ends the attempt
  even when the client normally retries lost connections.

## The hello document

`crates/comm/hello` (`orion-hello`). Anyone who connects may ask who the board is (`Identify`, with
a nonce) and is answered (`Identity`):

| Field | From |
| --- | --- |
| Node name, cluster, public key, interface revision | Orion |
| Clock, milliseconds since 1970 | Orion |
| `state`: `running`, `recovery` or `flasher`; in recovery, `recovery_why` | Orion |
| `security`: `on`, `off` or `damaged`; `security_generation` | Orion, from the board's record |
| `clock`: `synced` or `unset`, when the time sync measures | Orion, from the time sync |
| `settings_unread`: the settings given that nothing reads, when there are any | Orion |
| Facts about the board: name, type, value | Other programs |
| The asker's nonce | The question |
| Signature | The node's key, over a fixed label and everything before this field |

- **Signed.** `orion_hello::verify` checks that the document is signed by the key it names and answers the
  nonce that was asked. Any byte changed fails it, and so does the same document offered for
  another question. Whether that key is the board the asker meant to reach is the asker's to
  decide: a tool that knows the board checks the key, one that does not learns it here.
- **Orion invents no board facts.** A program that knows one publishes it as a topic named
  `hello.<fact>`; the document carries the newest value of each, in name order, up to 64 facts of
  1024 bytes. A longer value is left out, and the log says so once, with the fact's name, its
  size and the limit. When that program goes, its facts go.
- **What the board is doing is Orion's own,** as two text facts among the rest, signed with
  them: `state` (`running`; `flasher` when `hello.state = flasher`; `recovery`) and, in
  recovery, `recovery_why`, the reason, cut to 1024 bytes. A program that declares the topic
  `hello.state` or `hello.recovery_why` is refused, `denied`, with words that say these are the
  node's own; a fact by either name that reaches the document another way is left out. A tool
  knows a board in recovery, and why, from its first question (`Node::state`,
  `Node::recovery_why`).
- **So is its security switch,** from the board's record, as two more text facts: `security`
  (`on`, `off`, or `damaged` for a record that cannot be read or is not one, which is on) and,
  when the record was read, `security_generation`, its generation in decimal. No record is
  `off` with no generation. Recovery says them too. The broker reserves `hello.security` and
  `hello.security_generation` as it does `hello.state`. A tool reads them with `Node::security`,
  which is `Security::NotTold` from an older board.
- **So is whether its clock is set,** as the text fact `clock` (see [Time sync](#time-sync)),
  asked of the time sync each time the document is made. The broker reserves `hello.clock`.
- **So are settings nothing reads,** as the text fact `settings_unread`: each key or variable
  as it was written, `, ` between, cut to 1024 bytes; not there when there are none. The
  broker reserves `hello.settings_unread`. `docs/settings.md` says the rest.
- **Anyone may ask**, a key that has been granted nothing included.
- **Always answers.** It is in the comm core and needs nothing else running.
- Someone on the board who gives no nonce is not checking a signature and gets the document
  unsigned. Over the network it is always signed.

## The board's vital signs and Orion's own state

There is no metrics endpoint. What a dashboard or a tool wants to know about the board is a topic
(`orion-self-status`), subscribed to like any other:

| Topic | Fields |
| --- | --- |
| `orion.host` | `uptime_s`, `mem_total_kb`, `mem_available_kb`, `cpu_percent`, `temperature_c`, `load_1`, `load_5`, `load_15`, then `cpu<N>_percent` for each core and `temp_<sensor>_c` for each temperature sensor |
| `orion.comm` | `sessions`, `opened`, `rejected`, `requests`, `refused`, `unknown`, `dropped`, `panics`, `topics`, `ring_bytes` |
| `orion.state.<part>` | `state` (0 starting, 1 running, 2 retrying, 3 off), `failures`, `restarts`, `retry_at_ms` |

Every field is eight bytes, an integer or a float, little-endian.

`orion.host`'s fields are fixed when the comm core starts, from what the board has.
`cpu_percent` is the whole processor; `cpu0_percent` and on are each core, at most 16 of them.
`load_1`, `load_5` and `load_15` are the kernel's load averages. Each thermal zone, at most 8,
is a field of its own, named by its type in lowercase letters, digits and `_`: `cpu-thermal`
is `temp_cpu_thermal_c`. A zone with no type, or with a type an earlier zone has, is named by
its number: `temp2_c`. `temperature_c` is the hottest zone. Zones are looked for as
`thermal_zone0` to `thermal_zone63`; the kernel numbers them from 0, lowest free first.

Nothing is sampled while nobody watches. `orion.host` and `orion.comm` are read only while they
have a subscriber: the first gets a reading at once, then one every interval, and only the fields
that changed are published. When the last subscriber leaves, the reading stops and no timer is
left running. A part's state is published by the part when it changes, which costs nothing while
nothing does; that is how a link's backoff is visible.

These are topics the comm core publishes itself. The broker keeps them when nobody subscribes,
and refuses a client that declares over one or opens one to write.

## Time sync

The comm core can keep the board's clock right by itself (`orion-time`), so an image needs no NTP
daemon.

**Sources**, in rank order, in `time.servers`:

| Written | Is |
| --- | --- |
| `host[:port]` | an NTP server (SNTP, RFC 4330) |
| `peer://host[:port]` | another Orion node serving its clock |
| `tcp://host:port` | the same, asked over TCP, so time crosses TCP-only paths |
| `operator` | the clock of a connected operator who offers it |
| `gateway` | the default route's gateway, asked as an NTP server: a radio or controller often is one. Found again each time it is asked |
| `nt4` | the host `nt4.server` names, asked as an NTP server at port 123 |

A source that does not answer is passed over for the next, with nothing in the log: `gateway`
on a network with no way out, or whose gateway serves no time, costs one question a poll. What
was tried last is in `orion.time`'s `error` and in `orion/state`. `nt4` with no `nt4.server` is
an error at start.

**Modes**, in `time.sync`: `report` measures the offset and publishes it, never touching the
clock, so it is safe next to another daemon. `discipline` also adjusts the clock; it needs
`CAP_SYS_TIME`, and only reports while `systemd-timesyncd` runs.

**Rules.** The first correction after start is a step, whatever its size: nothing has read a
right time here yet. After it, offsets up to 0.4 s are slewed, the wall clock moved by at most a
millisecond each second. An offset over 0.4 s, the first or a later one, is stepped, but only
once two samples agree within 0.1 s. After the first synchronization the clock is never stepped backwards. After it, a step forward of over an
hour also needs more than one source's word: a second, different source that agrees within
0.1 s, or an operator's clock. The source that said it is left out of the next round so that
another is heard; if none agrees, nothing is stepped, and `orion.time`'s `error` says which
source says the clock is over an hour behind and that no other agrees. The first step after
start needs no second source: the board was off. Answers that took over 1 s are not
used. Polling starts at 2 s, then runs from `time.poll_min_ms` (64 s) doubling to
`time.poll_max_ms` (1024 s) while the offset stays under 50 ms.

**Sample times are not touched.** They are on `CLOCK_MONOTONIC`, and a correction, step or slew,
moves only the wall clock: samples taken across one keep their spacing, and their order. The
kernel's own slew (`adjtime`, the PLL that most NTP daemons use) is not used, because it changes
the rate both clocks run at: a third of a second slewed that way ran the sample clock half a
percent off for minutes. What turns a sample time into a wall time does change, and the topic
says when (`wall_jumps`, below).

**At start**, two floors: the last synchronized time, saved in the state directory, and the
hardware clock (`time.rtc`, `/sys/class/rtc/rtc0/since_epoch`; `off` for none). A clock behind
the later of them is stepped forward to it. A hardware clock before this build existed (1970,
after power-up with no clock battery) is no floor. Neither floor vouches for the clock: the saved
time stays the anchor for peers, and the clock is not synchronized until a source answers.

**What the kernel is told.** While disciplining, a slew or step marks the clock synchronized
(`STA_UNSYNC` cleared), so a kernel built with `RTC_SYSTOHC` copies it to the hardware clock
every 11 minutes. At start, when the clock has lost its sources, and when the time sync stops,
it is marked unsynchronized, and nothing is copied. The sources are lost after 8 polls in a row
with no answer, as NTP's reach register has a server gone: the clock is then no longer said to
be synchronized here, to the kernel, or to those it serves, and the time-synced file goes. The
rule against backward steps stays. Reporting never tells the kernel anything.

**Not set is the normal state** after power-up on a board with no clock battery. Nothing refuses
for want of time; the board says where it is:

- the hello document's `clock` fact, `synced` or `unset` (`Node::clock`);
- the announcement's `clock=` key, the same word, announced again within 2 s of a change;
- a line in `orion/state`: `clock: synced from <source>`, or `clock: not set (sources tried:
  ...; last: ...)`, with `time.sync = report;` first when the board only reports.

None of them is there when `time.sync = off`.

**Wrong sources** are passed over for the next in rank: any source whose time is before this
build existed, and a fleet peer over a day behind or over 400 days past the last synchronized
time.

**Serving.** `time.serve = addr:port` serves the clock as SNTP over UDP and TCP.
`time.interface = eth0, usb0` keeps it to those interfaces by name, as `peer.interface` keeps
the network way in: sockets of its own on each, opened when the interface is there and again
when it is made again; one that is not there holds up nothing and is said once. The answer says
how good the clock is: its source's stratum plus one when this board synchronized it, stratum 3
when another daemon did, stratum 10 with `time.serve_authority`, and "unsynchronized" otherwise,
which clients ignore: boards that have no time do not take each other's and call it
synchronized. When one of them gets the time, it serves it one stratum down, and the others
take it at their next poll. Over a session anyone may send `TimeRequest` and gets the board's clock
back in `TimeReply`, with time sync on or off.

**For an image.** A board with no clock battery, on a network that may have no server at all:

```
time.sync = discipline
time.servers = operator, gateway, nt4, peer://<another board>
time.serve = 0.0.0.0:123
time.interface = <the interfaces the other boards are on>
```

No `time.serve_authority`: a board with no time of its own is not a reference. With nothing
answering, the board says `clock: not set` and nothing is refused for want of time.

**An operator's clock.** The operator sends `TimeOffer` with its stratum (`orion.offer_time`,
`orion node offer-time`). Offering the time is the same power as setting it, so with security on
this needs an operator granted `clock.set`; any other session is refused `denied: needs the
grant clock.set`, and a program on the board is refused `denied`. With security off, any
session's offer is taken: that is what off means, here as everywhere. A board that does not
list `operator` in `time.servers` refuses an offer as `unsupported`. The board answers `TimeTurn`
and from then on sends `TimeRequest` on that session when it polls; the operator answers
`TimeReply`. The board measures the round trip on its own monotonic clock. An offered time is
held to the build's date as every source is (a computer's clock can be wrong), and
`orion.time`'s `source` names whose it is: `operator <name>`, with `(key <first 8 hex>…)` for an
operator that proved its key. When the operator's session ends, the next source in rank is used.

**State** is the topic `orion.time`, published when it changes: `mode`, `synced`, `source`,
`offset_ms`, `delay_ms`, `stratum`, `last_action`, `error`, and `monotonic_to_wall_ns`: added to
a sample time on this board, which is on `CLOCK_MONOTONIC`, it gives the wall time. It is
published again when it has moved by more than a millisecond. `wall_jumps` counts the times the
sync has moved the wall clock at once since the comm core started (a slew is not one, nor is a
clock set by another program); the last was by `wall_jump_ns`, at the sample time
`wall_jumped_at_ns`. A sample whose time is before that was taken before the jump, and the wall
clock then said `wall_jump_ns` less than `monotonic_to_wall_ns` gives for it. `nt4_offset_us` and `nt4_rtt_us`
are the NT4 server's clock, while the NT4 gateway is joined to one ("As a client of a server
somewhere else"). `TimeRequest` says which clock to
answer with: the wall clock for time sync, the monotonic one for a topic link. `time.synced_file`
(`/run/orion/time-synced`) exists while the board disciplines the clock and it is synchronized.

## Links

A link is one more carrier of the one wire (`orion-link-serial`). Frames are COBS-encoded and
end in `0x00`, so a receiver finds the next frame after any noise. What is on the other end says
hello like any client, with the role `device`, and the server knows it as the device named after
the link.

A serial link is written `name=path@baud` (`uart0=/dev/ttyAMA0@115200`): 8 data bits, no parity,
one stop bit, no flow control. Opening a port raises DTR. The link builds on Linux, macOS and
Windows: on Unix the port is a tty the async runtime waits on; on Windows, which gives a serial
port nothing to wait on, a thread sits in each blocking call and hands bytes across through a
fixed ring each way (`ThreadedStream`).

**A tool with a key signs its session** (`crates/core/msg-session`, `link_sign`). The far end of
a link is the link's device unless it proves a key. A tool that holds one starts with the
handshake of `orion+tcp`, carried in link frames (kinds `0x90` to `0x93`): each side proves its
key over both sides' fresh values, and an ephemeral exchange gives them a secret. The board knows
the tool by its key, as on the network: an operator, with what the trust store grants it, or a
pinned peer; a revoked key is refused. Every frame after travels inside a sealed frame (`0x94`)
with a MAC under that secret and a count, so nothing on the cable can be changed, added, dropped
or played back: a frame that fails its check ends the session, and the next frame on the link
starts over. A handshake has 5 seconds. A link with no trust store (none is configured that way
today) says it takes no signed sessions. A device that says hello is a device, as before, with
security on or off.

Recovery takes signed sessions on its links too. Its trust store holds the recovery keys
(`recovery.keys`) and nothing else, each an operator granted `login`, read again every couple of
seconds: a person with a recovery key gets a shell over the USB cable of a board in recovery.

**A link's frames are at most 8192 bytes**, what the far end's decoder takes, and on a signed
session 32 fewer, for the seal. A session on a link is never sent a larger frame, whatever its
hello says it takes: the welcome's `max_frame` is the smaller of the two. An answer too large is
refused instead, `buffer_too_small`, so the caller hears why rather than waiting for a frame
that could not arrive. A hello too large says so with its size and the limit: `the hello is
<n> bytes, over the <limit> bytes a frame to this session may be`.

**A link never gives up.** A port that can't be opened, or that fails, is opened again 250 ms
later, for as long as the program runs. A link is a way into the machine, and ways in are not
backed off. Its state (running, or retrying and when) is reported as it changes.

**A silent link costs nothing.** The server gets a connection only when a whole valid frame has
arrived. Until then one task waits for the port to become readable: no session, no timer, no
allocation. A device that stops talking loses its session to the heartbeat deadline, not the
port.

**A hello on a link always begins a session.** The far end of a link can start over without
the board seeing anything go: its program restarted, or its cable came out and went back in
while the board's side kept the port. So a hello (or a request for a signed session) that
comes inside an open session on a link ends that session and begins the next, rather than
being taken as out of turn and lost, which would leave the other end waiting for a welcome that
never comes. Each connection on a link has a number, and only the newest writes: what an ended
session still had to send never reaches the next. A frame that is not a hello, where a hello
was due, is answered `Reject { NoSession }`: the other end thinks it has a session the board
does not, and is told so at once instead of finding out by its own deadline.

**A link that crosses a network** (feature `sealed`). A person's computer with the device on one
of its ports can carry the port's bytes to the board over TCP. The handshake is signed by the
board's key and the operator's; the operator must be enrolled and granted the action
`link.attach`. After it, every byte is in a sealed record (ChaCha20-Poly1305, a key per
direction, counter nonces, key rotation every 2^20 records or 10 minutes), so nobody between the
two can read the device's traffic or put a frame into it. The board takes one such device at a
time; handshakes run side by side, so a caller that says nothing holds nobody up.

**A CAN bus** (`orion-link-can`) carries the same frames cut into segments, one per CAN frame: 7
bytes each on classic CAN, up to 63 on CAN FD. A bus has many devices. Each has an address, and
its two identifiers are the bus's base pair plus that address, so lower addresses win
arbitration. Each device is its own session, known as `<bus>.<address>`; one that stops talking
loses its session and the others are not touched. A whole frame that a session is not reading
is dropped and counted: one slow session does not hold the bus. The socket receives only the
identifiers of the bus's devices, and is opened again every 250 ms after it fails. A bus's
frames are at most 4096 bytes, what its reassembler takes: as on a serial or USB link, a session
on it is never sent a larger one, and an answer too large is refused, a hello saying its size.
The bus's tests run on a bus in memory everywhere. Its one test over the kernel's CAN sockets
(`crates/comm/link-can/tests/vcan.rs`) needs a `vcan0` interface. The gate's machine has none, so
there the test finds none, says `UNTESTED` and passes having tested nothing.

## Devices as resources

A device on a link declares topics with the broker and registers actions with node logic, as any
program does. What it cannot afford is to be a provider as well, so the device gateway
(`orion-device-gateway`, feature `devices`) is one for it. It wraps the broker and the relay and
notes what a session with the role `device` declared or registered once the service took it.
Then, from a session of its own in memory, started with the first device, it writes one resource per device: named after the
device's hello, of kind `device`, listing its topics and its actions (`<resource>.<action>`).
A client finds it, reads it and drives it like any other resource.

- **A device that goes is `Lost`, not gone.** Its record stays; when it comes back and declares
  again it is `Ready`, with what it declares now.
- A record is written when it changed, never on a timer. One node logic did not take (it is
  restarting) is written again a second later, until it is.
- Devices may register actions, answer runs and take files: the relay's routes for those admit
  devices as well as programs on the board.

### Devices on a computer's USB ports

A desktop app that embeds the local server (`orion-local-server`, feature `devices`, with
`LocalServerConfig::devices` set) finds microcontrollers on the computer's USB serial ports by
itself: no setup, no command, no list of products (`orion-serial-ports`). Every USB CDC-ACM port
is a candidate: on Linux a tty whose driver is `cdc_acm`, on macOS `/dev/cu.usbmodem*`, on
Windows a USB COM port. That covers a chip's built-in USB serial/JTAG port and a firmware's own
CDC-ACM port alike.

- **Found by what it answers.** A candidate no other program has open is opened and listened
  to, read only, for 3 seconds (the window starts again with each whole frame). A device says
  hello first, so nothing is written to a port until it has: a port that says a hello with the
  role `device` becomes that device's link, served like any other, and its device is a resource
  as above, named after its hello. A port that says nothing of the kind is closed and left
  alone (`LeftAlone`, saying why), not opened again until it is unplugged.
- **Unplugged and plugged in again.** Ports are listed again every second. A port that left
  the list, or changed, has its session closed and is forgotten: the device's resource is
  `Lost`. Plugged in again, under whatever name the computer gives it, it is listened to anew
  and its resource is `Ready` again.
- **One device, one port.** A second port whose device says a name already served waits
  (`Waiting`, naming it) and is tried again every 5 seconds: a resource is one device. A
  firmware gives each board its own hello name (at most 48 bytes).
- **Why a session ended.** What a served port carries that is not a frame, since its last
  whole frame, is kept: the newest 4 KiB (`UNFRAMED`). When the device's session ends, for its
  heartbeat, a hello that starts it over, or an unplugging, that is the port's `last_fault`
  (`text`, `at`): what a firmware prints as it panics, or its boot loader as it starts again.
  The text is lossy UTF-8 with no control characters but line breaks and tabs, and is the
  device's own: untrusted. The fault stays, across the next session and across unplugging for
  a port that says its USB serial number, until another session ends with one. A port whose
  link holds it with no session open is `Listening`: a board that restarts after a panic comes
  back with no unplugging. A device built on the device crates (`StreamDevice`, `StreamPort`,
  `AsyncStreamPort`) sends a `0x00` before its first frame after it starts, is reset, or its
  session ends: what it printed before is then a packet of its own, its hello decodes the first
  time, and the fault holds the printed text alone. A firmware of its own does the same.
- **Let go on request.** `LocalServer::release_port` closes a port and leaves it alone, for a
  flasher or a console; `listen_again` takes it back. `device_ports()` says each port's state.
- A port another program has open, or that does not open, waits (`Waiting`, saying why) and is
  tried again every 5 seconds; a device link never gives up while its port is listed. A port
  left alone and then given a device's firmware without being unplugged (a chip's built-in port
  can stay through a reset) is taken back with `listen_again`: a flasher releases the port
  first and asks for it back after.

## Discovery

A node can find the others of its cluster on the local network (`orion-discovery`, mDNS/DNS-SD
behind feature `mdns`). It browses the service `_orion._tcp`, which the comm core's responder
announces ([Announced by name](#announced-by-name-mdns)); a build without the responder
announces it from discovery itself, with the same record less `level`, `state` and `security`.

Addresses come from the announcement; IPv4 is tried before IPv6, and link-local IPv6 addresses
are left out because they need a scope.

**Discovery only finds peers. It never makes one trusted.** Anyone on the network can announce
anything. Announcements from other clusters, malformed ones and the node's own are ignored. A
peer of this cluster is listed with one of these states, asked of the keys each time:

| State | Meaning |
| --- | --- |
| `discovered` | Seen. Not trusted, not connected to. |
| `enrolled` | The key it announces is the key held for its name. |
| `revoked` | Its key was revoked here. Never enrolled again by itself. |
| `key mismatch` | It announces another key than the one held for its name. Not followed. |
| `incompatible` | It speaks another wire version. |

A peer becomes enrolled when a person pins its key after comparing the fingerprint, or, when the
cluster has a shared enrollment key, when both nodes prove they hold it. With that key set, a
node enrolls with every discovered peer by itself over `orion+tcp`, requiring the peer to hold
the key it announced, and tries again from 5 s doubling to 5 minutes when it fails.

A peer stays listed until it says goodbye or its announcement is not refreshed within the
time-to-live (120 s). That only drops it from the list: its key stays held. The rest of the comm
core is told when an enrolled peer is present, has moved to other addresses, or has gone, which
is what keeping a connection to it needs.

**A USB link** (`orion-link-usb`) is the same byte stream over handles the comm core is given.
The comm core never opens hardware: the program that owns the board's hardware finds the device
or sets up the gadget function, opens it, and sends `LinkOffer` on the board's socket with the
open descriptors attached. Only a program on the board may. A handle is a stream (one descriptor
that can be waited on), a pair of blocking endpoints (a thread sits in each, so nothing is
polled), or, with feature `bulk`, a USB device with the interface and bulk endpoints to use. A
link with no handle opens nothing and waits. When a new handle is offered for a link that has
one, the device was unplugged and is back: the old stream ends and the link goes on over the new.

- **The host going away lets the endpoints go.** A gadget's endpoints fail the call in flight
  with `ESHUTDOWN` when the host is unplugged, resets or unconfigures, or the function is
  disabled or unbound, and `EAGAIN` or `EIO` after. The function cannot be reset while anyone
  holds its files (`FunctionFS instance is still held`), so waiting for the host never means
  holding them: the thread that hit it closes its endpoint and stops the other, the end
  descriptor is closed with them, and the session over the link ends. The link opens nothing
  itself: it waits for the next `LinkOffer`, which the holder makes once the function is bound
  and enabled again (its `ENABLE` event). Any other error, or the end of a file, ends it the same
  way. So `EAGAIN` must never mean "nothing yet": endpoints offered non-blocking are made
  blocking when they are taken.
- **A reader let go hands on what it reads.** A read already in flight cannot be taken back.
  If the holder offers the same endpoint files again while the old stream's thread is still in
  its read, the host's next bytes may come to that thread. So the stream that took over is told:
  what the old one still held when it was let go, and whatever its thread reads after, go to the
  new stream ahead of the new stream's own bytes, in the order they came. The old thread checks
  before every read whether it was let go, and ends after handing on.
- **Taking endpoints back.** An offer of endpoints may carry a third descriptor, the end (a
  pipe, an eventfd, a socket). When it becomes readable or its other end is closed, the link
  lets go of all three and waits for the next offer. The holder needs this to take the function
  down or mount it again, which the kernel refuses (`EBUSY`) while the comm core has copies.
  Without an end descriptor the comm core keeps them until the link ends some other way.

## Announced by name (mDNS)

The comm core announces the board on the local network (`orion-mdns`, an mDNS responder,
RFC 6762 and 6763), so it is found by name: `<name>.local`, the node's name with any `.`, `_`
or `:` made `-`. It is built into the image's `orion`, not into recovery, and runs unless
`mdns = false`; `mdns.interface` names the interfaces it is announced on (every one that is up
otherwise). It is the same with security on or off: the record says which.

It announces, each only on the interfaces where its way in can be reached (the address it
listens on, or every one, and the interfaces it is kept to, if any):

| Service | Port | TXT |
| --- | --- | --- |
| `_orion._tcp` | the network way in (`peer.listen`) | below |
| `_ssh._tcp` | the SSH way in (`ssh.listen`) | none |
| `_sftp-ssh._tcp` | the SSH way in, which serves SFTP | none |

A way in that listens on the loopback address alone is not announced, and a board with no way
in announces nothing, not even its name. Each interface is answered with its own addresses
(A, and AAAA where it has them, its link-local `fe80::` one among them). It speaks IPv4 in
`224.0.0.251` where the interface has an IPv4 address, and IPv6 in `ff02::fb` where it has an
IPv6 one, link-local included: a link with IPv6 alone, as a direct cable with no DHCP and IPv4
link-local off has, is answered and browsed all the same. A link-local address means something
only on its link, so the boards a board hears are listed with the interface each such address
came in on as its zone, `fe80::1%eth0`, to a reader on the board itself: the zone never leaves
the host it is of.

**The `_orion._tcp` TXT record** is the one peers and clients browse. Its instance is the
board's name; what to connect to is in its SRV record and the host's addresses.

| Key | Value |
| --- | --- |
| `v` | TXT layout version, `2` |
| `id` | the node's name |
| `pk` | its ed25519 public key, 64 hex characters: the key the session's handshake proves |
| `wv` | wire protocol version |
| `rev` | highest interface revision |
| `cl` | cluster name |
| `tcp` | where it takes `orion+tcp` connections |
| `level` | the additive level it speaks (`Welcomed::level`) |
| `state` | `running` or `flasher` (recovery announces nothing) |
| `security` | `on`, `off` or `damaged`, as the hello document says |
| `clock` | `synced` or `unset`, as the hello document says; only when the time sync measures. Announced again when it changes |

- **Keys are read by name, in any case, and a key a reader does not know is left.** A key added
  keeps `v`; `v` changes only when a key changes meaning. A reader of layout 2 that predates
  `level`, `state` and `security` reads the record whole and leaves those three.
- **At most 478 bytes**: a 63-byte name, a 252-byte cluster and the longest values. The whole
  answer for `_orion._tcp` is about 800 bytes, in one packet.
- **A cluster name longer than 252 bytes** is more than a TXT string carries. `_orion._tcp` is
  then not announced; the board's name and SSH still are. The log says so at start, naming
  the setting, and `orion/state` says it under `mdns:`.

**A name is claimed before it is used.** The responder probes for its names three times, a
quarter second apart, then announces twice, a second apart. If another answers for one, it
takes `<name>-<4 hex>`, the first four hex digits of its key's fingerprint as `orion keys`
shows it, and probes for that; the log says which name it announces under. It answers a probe
for a name it holds at once, and says goodbye (its records with no life left) as it stops.

**An announcement proves nothing.** Anyone on the network can announce any name, key or state.
The record says where to connect and which key to expect; the session's handshake is what
proves the key. Discovery treats a peer it browsed exactly as before: listed, not trusted.

### Names and services the image declares

A product on the board can be found by a name of its own, with no setup on the computer
that looks for it: the image declares it, in files under `mdns.declared`
(`/etc/orion/mdns.d` unless set). Orion holds no product's name. Each `*.conf` file there,
in name order:

```text
# The camera's web page.
alias camera
service _http._tcp 5800 path=/
```

- **`alias NAME`** is a name the board also answers to, `camera.local`, with the same
  addresses as its own. It is one DNS label: 1 to 63 of `a-z`, `0-9` and `-`, not at
  either end.
- **`service TYPE PORT [TXT...]`** is a service announced under the board's own name
  (`<name>._http._tcp.local`), so two boards declaring it never conflict. Its type is
  `_name._tcp` or `_name._udp`, the name 15 bytes at most. Its TXT strings are each
  `key=value`. It is announced on every interface the responder answers on. A type the comm
  core announces itself is refused.
- **A file is root's and written by no one else**, as `offers.file` is. One that is not, or
  that has a line that does not read, is skipped whole. The log says so, naming the file and
  the line, and so does `orion/state` (`mdns: <file>: <why>; skipped`). The other files are
  still taken: the announcement is a way into the board, and is not given up for a file.

**An alias is claimed as a name is, and never renamed.** It is probed for three times a
quarter second apart, apart from the board's own name, then announced, answered and
defended. If another board answers for it (two boards with the same product), this board
does not claim it and does not rename it. Its own name still answers, and the log says once
`camera.local is answered by another board`. `orion/state` says where each alias is, as it is
when read:

```text
mdns: alias camera.local held
mdns: alias camera.local not held: another board answers for it
```

It is tried again when the other board lets it go:

- at once, on that board's goodbye;
- otherwise when a question for it, asked every 60 seconds while it is not held, goes a
  second unanswered (a board unplugged).

Of two boards probing for one alias at once, one holds it (RFC 6762 §8.2). Conflicts count
toward the responder's limit of 15 in 10 seconds, after which it waits 5 seconds to probe
(§8.1). A held alias says goodbye with the board's other records as the comm core stops.

**Declared while the board runs.** What is installed after the image, an add-on, declares
its names and services the same way, in `mdns.declared_runtime` (`/run/orion/mdns.d` unless
set), with the same format and the same rule: root's files, written by no one else. Both
directories are read at start, `mdns.declared` first. Its installer writes or removes its
file, as root, and then asks for them to be read again: `Orion::reload_mdns_declared`,
`orion mdns reload` (`MdnsDeclaredReload`, level 13). Only root on the board may (with
security off, any program on it).

- **What went is said goodbye to, and nothing else.** A service or an alias no longer
  declared is withdrawn with a goodbye (RFC 6762 §10.1). The board's own name and services
  are not touched, and an alias still declared keeps its claim: nothing that stays flickers
  on the network for another's install.
- **What is new is announced**, and a new alias is claimed from the start, as at boot.
- **The answer says what is declared now**, each alias and each service as `TYPE PORT`, and
  each file skipped with why, as `orion/state` then says. A board that announces nothing
  (`mdns = false`) refuses it `unsupported`.

### The host name, set over a session

A person names a board for what it does (`left`), and finds it as `left.local`, without
reflashing it: `Orion::set_host_name`, `orion name set left` (`HostNameSet`, level 11).
`HostNameAsk` asks the same answer and changes nothing (`Orion::host_name`, `orion name
show`): any session on the board or any operator may, with no grant.

- **It renames the host, never the node.** The kernel's host name and `<name>.local` change;
  `node.name` stays the node's identity, which records, placement and other nodes know it by.
- **The name** is one DNS label, as an alias is, taken as lowercase. Anything else is refused
  `invalid name`, in words, and nothing is kept. An empty name sets the board back.
- **Who may:** an operator granted `name.set`, and on the board root and the users
  `name.uids` lists (`name.uids = app, 1001`). Any other is refused `denied`, in words. With
  security off, anyone, as everywhere.
- **Kept** in `<state.dir>/host-name`, with the name the board had from its image: written
  whole and then put in place, so a power cut leaves the old file or the new. Set back, the
  file is removed. The image's root file system is not touched.
- **Applied at once, and at each start** with a name kept:
  - the kernel's host name is set by the login helper, the one process that may, which checks
    the name again itself and answers only the comm core's user. A comm core with no
    `login.helper` keeps the name and announces it, and says `hostname not set: no login
    helper`;
  - the responder says goodbye for its names and claims the new one, as at start: a name
    another board holds becomes `<name>-<4 hex>`.
- **The name from the image stays answered**, `<default>.local`, whatever the board is called
  and whatever became of the name it was given (another board's, or set back). It is the
  kernel's host name the first time the comm core starts without a name kept, and kept with
  the name from then on. It is claimed as an alias is, and never given up: it is the board's
  alone, so another board answering for it is not believed. Two boards given the same name are
  still found apart by theirs. The aliases the image declares stay as declared.
- **Said** in the answer (the name, the one from the image, and what was not done) and in
  `orion/state`, which is made again for each reader:

```text
host name: left (set; from the image board-5a1e; node name board-5a1e)
host name: board-5a1e (from the image)
```

### The boards heard

The responder also listens for the other boards' `_orion._tcp`, on the same sockets
(`orion_mdns::Browser`), and the comm core says what it heard in `orion/boards`. No socket,
task or thread is added. It runs wherever the board is announced, with security on or off.
Nothing is connected to and nothing is trusted because of it.

- **What it sends.** One question, `_orion._tcp.local PTR`, to the group on each interface it
  announces on: when the interface comes, once more a second later (a board that announced
  itself in that second does not say it again so soon, RFC 6762 §6), then every 60 seconds and
  up to 2 seconds more. The answers go to the group, so one question serves every board that
  browses, and a board that hears another ask the same of everyone puts its own question off by
  a full interval. A quiet network of three boards carries about one question and three answers
  a minute, and the browse wakes the responder for nothing else.
- **What it keeps.** Each board's SRV, TXT and its host's addresses, from what comes from port
  5353 and not from this board. A board is dropped at its goodbye, and 150 seconds after it was
  last heard (two questions may go unanswered); an address 150 seconds after it was.
- **Bounded.** 64 boards, 8 addresses each and a TXT record of 1,024 bytes. One more board is not
  kept, and is counted. With security on, a board whose announcement names the key pinned for
  its name always has a place: it takes the place of the board the keys do not know that was
  heard longest ago, so names nobody knows cannot keep a pinned board off the list. Pinned
  boards do not take each other's places. An announcement can copy a pinned board's name and
  key, so this keeps pinned boards listed; it does not make the list true.
- **`orion/boards`**, made when it is read, one line a board, by name, under a line naming the
  columns: `name addresses port key cluster state security clock trust heard_ms_ago via`. A value
  the board does not say is `-`; addresses are `,` between. A link-local one has its zone
  (`fe80::2%eth0`, the interface it was heard on) for a reader on this board alone, over its
  socket; to a reader elsewhere it is the address alone, since that interface is this board's
  and means nothing there. A value with a space or a control
  character has `_` for it. `key` is the fingerprint of the announced key. Last, when boards
  were not kept: `not listed: N announcements of boards past the 64 kept`.
- **`trust`**, how this board's keys know the board, asked each time the file is made: with
  security on, `enrolled` (the key pinned for its name), `key-mismatch` (another key is
  pinned for it), `revoked`, or `discovered` (not known); with security off the keys are not
  asked: `open`. Before any of those, `incompatible` for another wire, and `unreadable` for an
  announcement with no name or key that can be read. Boards of other clusters are listed, with
  their cluster.
- **`via`**: `pass` when this board passes a connection on to the board (security off, and a
  network way in, a usable name, port and peer address), so a computer that reaches this
  board and not that one opens a session with it as `orion+tcp://<this board>/<name>`; `-`
  otherwise. A reader of a board from before this column reads `-`.
- **Watched by the topic `orion.boards`**, fields `listed` (how many) and `changes` (a count
  that moves when the file would say something else, a board heard again aside). It is
  published only when they change. A program subscribes, and reads `orion/boards` again when
  `changes` moves.

## Passing requests to node logic

Records, and later workloads, actions and files, are node logic's to answer, and node logic is
another process. There is no second protocol for it: `orion-relay` is a service like the
others.

- Node logic connects on the board's socket with the node role, which the socket offers to
  root and to `socket.node_uids`, and sends `NodeAttach` with the kinds it answers.
- A request of one of those kinds goes through the one check here, at the door, like every
  other. If it passes it is sent to node logic inside `NodeRequest`, which names the session,
  the request's `seq` and the caller. Node logic never sees a request that was refused.
- Node logic answers with `NodeAnswer`: a session, a kind and a payload. The relay sends that
  frame to that session as it is. A session that is gone is not node logic's failure.
- When a session ends that node logic was passed a request from, it is told with `NodeGone`.
  When such a session on the board's socket goes quiet past the idle time, or is heard again,
  node logic is told with `NodeQuiet` (how long it has been quiet; zero when heard again).
- When node logic attaches after one before it, every session that one was passed a request
  from, and every session refused while it was away, is sent `NodeBack`: node logic knows
  nothing of it now. The client writes the program's resources again on it.
- With no node logic attached, or for a kind it did not name, the request is refused with
  `unavailable`. Nothing else in the comm core notices that node logic is away.
- A request that stands, a watch or a registered action, is kept and passed again to the node
  logic that comes back. So a program that was watching goes on being told, and one that
  added an action still has it, without asking again. A watcher may be told a version it
  already has: the same record again. A session may have 1024 standing; one more is refused
  as `busy`. One that node logic refuses does not stand.
- When node logic dies with requests it was passed and had not answered, a read, a write, a
  run under way, each caller is refused with `unavailable` then, and does not wait for ever.
- One node logic at a time: when another attaches, the one before is closed.
- A request too large to pass to node logic once wrapped is not node logic gone. An
  `ActionResult` is passed on failed in its place, its output left out and its words saying
  "output of the action is N bytes, over the M-byte limit", and the program that sent it is
  refused with the same words. Any other kind is refused with its size and the limit. An answer
  too large for the session it goes to is sent the same way when it is an `ActionResult`, and
  dropped with a warning otherwise. Either way every session goes on.

Which kind asks for what, and who may ask, is a table of routes in the relay.

| Kinds | Who may ask |
| --- | --- |
| `Put`, `Get`, `Watch` | programs on the board, apps, operators with the grant, peers; node logic takes of an app's only what it writes to a resource of its own |
| `FileBegin`, `FileChunk`, `FileCommit`, `FilePull` | programs on the board, operators with the grant, peers |
| `FileSink`, `ExecutorOffer` | programs on the board. It stands |
| `FileStatus` | programs on the board; node logic takes it only from the receiver of that transfer |
| `WorkloadPut`, `WorkloadRemove` | programs on the board, operators with the grant, peers |
| `ExecutorReport`, `ExecutorInventory` | programs on the board; node logic takes them only from an executor |
| `Register` (an action) | programs on the board, apps; node logic takes an app's only for a resource of its own |
| `Run` (an action) | whoever the action was registered for; for one not registered here, programs on the board, operators with the grant, peers |
| `Progress`, `ActionResult` | programs on the board, apps; node logic takes them only from the program that has the run |
| `Cancel`, `Attach` | programs on the board, apps, operators, peers; node logic takes them only from the run's caller, or whoever started it |

**Actions and the one check.** The list of actions is node logic's, but who may run one is
decided here. A `Register` stands, so the relay holds it, and it carries the action's policy.
A `Run` names an action and a target; the relay finds the standing `Register` with the same
name and target and gives its policy to the check. So node logic is only ever handed a run of
one of this node's actions that was allowed, and registering an action without a policy is not
something the wire can say. With no such registration the action may be another node's: the
run is let through for anyone this node knows, and node logic carries it to the node that has
the action, where that node's door decides by the policy it was registered with, or answers
`not found`.

A `Cancel` that node logic passes to the program that runs it says why: the caller asked, the
caller's session ended, the deadline passed, or node logic is stopping. Node logic sets the
reason. What a caller says is not kept, except from a peer passing on why it stopped a run it
carried. Older bodies without the byte read as "not said".

## The comm core as a program

`orion-comm-app` puts the parts together. It needs nothing else on the board: no node logic, no
other program. Its settings, with the file and the environment they come from, are in
[`docs/settings.md`](settings.md).

Under systemd (`Type=notify`) the comm core sends `READY=1` once every way in is up, with a
status line saying what it serves, `WATCHDOG=1` every half of the watchdog timeout, and
`STOPPING=1` when asked to stop. The "alive" message is sent from the comm core's own thread:
one that no longer turns stops saying so, and is restarted.

A part that cannot start stops the start, and the error names the part: the socket another
comm core holds, a bus whose identifiers cannot work, an NT4 mapping that cannot be declared. A
link with nothing on it is not such a failure: it starts, keeps trying, and says so in
`orion.state.link.<name>`. Nor is a way in whose address cannot be listened on yet (network,
WebSocket, SSH, NT4): it is tried again until it does.

