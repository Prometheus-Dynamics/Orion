# Elastic against a board's NT4 server: the check by hand

Elastic's NT4 client is Dart and needs Flutter, so it is not run headless here, as
AdvantageScope's is (`advantagescope.sh`). This is checked by hand in a board session, with the
real app. The steps take one board serving NT4 and one laptop on its network.

## What Elastic does, from its source

The source read is `lib/services/nt4_client.dart` at 11386715 (sha256 d5cf27a5…09b8).

- **It connects** to `ws://ADDRESS:5810/nt/Elastic`.
  - The first attempt is 1.5 s after start, then every 500 ms until connected.
  - It asks for no plain HTTP first, unlike AdvantageScope.
- **It offers** `networktables.first.wpi.edu` (4.0) before `v4.1.networktables.first.wpi.edu`.
  - Orion picks in its own order and takes 4.1.
- **On 4.1 it opens a second connection** with subprotocol `rtt.networktables.first.wpi.edu`.
  - The second connection uses the same name, `/nt/Elastic`.
  - Its clock pings go only there.
  - If they go unanswered, it counts the server as gone and drops the main connection: it
    connects and drops over and over.
- **Its subscriptions** carry `periodic` (0.1 s unless the widget asks otherwise), `all`,
  `topicsonly` and `prefix`. Orion takes all four.
- **It publishes** when a widget writes: a toggle, a text or number entry, a chooser. Only the
  names in `nt4.accept` reach the board. Other names stay on the NT4 server.

## Needs

- **Board image:** Orion at f36588ec or later, for the RTT connection. On an older image,
  Elastic connects and drops over and over (see above).
  - 534d5785 or later is also needed: before it, a program that declared its topic again
    stopped waking the gateway.
- **Board config:** the board serves NT4 on a port of its own: `nt4.listen = 0.0.0.0:5810`.
  - Elastic always uses port 5810.
  - `nt4.listen = ws` puts NT4 on the WebSocket listener's port. Elastic cannot reach it there
    unless that port is 5810.
- **Elastic:** v2026.1.2, the latest release (`Elastic-Linux.zip` or the build for the
  laptop). Record its sha256 in `downloads.md`.
  - `Elastic-Web.zip` is the same app in a browser: serve its files on localhost and open the
    page. It differs in one way on the wire: it sends a whole number as an integer.
  - In its settings, set the address to the board's address rather than a team number.
  - Leave the port at 5810.

## Steps

### 1. Record the board's rules first

`set` replaces the lists. Step 7 puts back what is recorded here.

```bash
orion nt4 show
```

### 2. Map the check's topics

Pass the board's own rules from step 1 as well, each as its own `--publish` or `--accept`.

```bash
orion nt4 set \
  --publish 'ref.out:d=double@/Ref/out/d' \
  --publish 'ref.out:s=string@/Ref/out/s' \
  --publish '*ref.burst:n=double@/Ref/burst' \
  --publish 'ref.wave:n=double@/Ref/wave' \
  --accept  'ref.in:v=double@/Ref/in/v'
```

### 3. Start the sources on the board

Run each in its own shell.

```bash
orion topic publish ref.out d:float=1.5 s:text=hello --hold 1800000
```

```bash
orion topic publish ref.burst n:float=7 --rate 120 --hold 1800000
```

```bash
i=0; while :; do i=$((i+1)); orion topic publish ref.wave n:float=$i --hold 200; done
```

The last one needs its `--hold`: a program that ends as it publishes is gone before the
gateway next reads, and its value with it.

### 4. Start Elastic and check each point

Record pass or fail and what was seen for each.

| # | Check | Pass |
| --- | --- | --- |
| 1 | Connection | It shows connected within a few seconds and stays connected for 5 minutes. There is no repeated "attempting to reconnect" in its log. |
| 2 | RTT | Its log says `RTT protocol connected on ADDRESS` once. There is no repeated `Failed to connect to RTT`. |
| 3 | Topic tree | Adding a widget lists `/Ref/out/d`, `/Ref/out/s`, `/Ref/burst` and `/Ref/wave`. |
| 4 | Values | A text display shows `/Ref/out/s` = `hello`, and a number display shows `/Ref/out/d` = 1.5. |
| 5 | Steady stream | A graph of `/Ref/wave` climbs by about 5 a second with no flat steps longer than a second. |
| 6 | Fast field | A graph of `/Ref/burst` stays live. On the board, the `woken` counter in `orion nt4 show` goes up between two runs a few seconds apart. |
| 7 | Close and reopen | Remove the `/Ref/wave` graph, wait 5 s, add it again: it climbs again from the current value. |
| 8 | Write back | Bind a number entry to `/Ref/in/v` and enter 42: `orion topic read ref.in` shows 42: what Elastic shows is only what it sent. `taken` in `orion nt4 show` goes up. |
| 9 | Board restart | Restart the comm core (or the board): Elastic reconnects on its own, the values come back, and nothing needs touching in Elastic. |
| 10 | Two windows | A second Elastic on another laptop connects too, and both show values. Both are named `Elastic`, which is fine. |

### 5. Report

Report for each check: pass or fail, what was seen, and the Orion head, image and Elastic
version. A failure is reported with Elastic's log lines and the board's journal for the comm
core from the same minutes. It is not rerun until its cause is named.

### 6. Stop the sources

Stop each with Ctrl-C.

### 7. Put the board's rules back

If step 1 showed rules set live, run `orion nt4 set` with the recorded rules. Otherwise:

```bash
orion nt4 reset
```
