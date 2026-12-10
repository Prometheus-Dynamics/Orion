// The AdvantageScope dashboard's own NT4 client (`NT4.ts`, fetched unmodified by
// advantagescope.sh) driven by lines on stdin, saying what it sees on stdout as the reference
// server does (server/server.cpp), so the same checks read both.
//
//   node --experimental-strip-types advantagescope.ts DIR HOST PORT
//
// Says `ready PORT` at once, then `connected` and `disconnected` as the client does.
// Commands, each answered `ok`, made the way AdvantageScope's own data source makes them
// (NT4Source.ts, its "low bandwidth" mode, the default):
//   topics          the topic tree: announcements only, of every topic (`[""]`, by prefix)
//   watch NAME      a view of NAME: its values, every one, by prefix (`subscribe([NAME],
//                   true, true, 0.02)`)
//   unwatch N       the Nth view closed (from 0, `topics` counted in turn)
//   quit            stops
// What it sees: `ann NAME TYPE`, `unann NAME`, and
// `val NAME TYPE TIME_US TIME_US ARRIVED_US VALUE`: the value's time on the server's clock,
// and the server's clock when it arrived as the client reckons it (-1 when it cannot).

import * as readline from "node:readline";

const [dir, host, port] = process.argv.slice(2);
// Node has no CloseEvent before 23: the browser's, for the client's own close path.
(globalThis as any).CloseEvent ??= class extends Event {
  reason = "";
};
const { NT4_Client } = await import(dir + "/src/NT4.ts");

function say(line: string) {
  process.stdout.write(line + "\n");
}

function render(value: unknown): string {
  if (Array.isArray(value)) return value.map(String).join("|");
  return String(value);
}

let client: any;
client = new NT4_Client(
  host,
  [Number(port)],
  "advantagescope-check",
  (topic: any) => say("ann " + topic.name + " " + topic.type),
  (topic: any) => say("unann " + topic.name),
  () => {},
  (topic: any, timestamp_us: number, value: unknown) => {
    const arrived = client.getServerTime_us();
    const time = Math.round(timestamp_us);
    say(
      "val " + topic.name + " " + topic.type + " " + time + " " + time + " " +
        (arrived === null ? -1 : Math.round(arrived)) + " " + render(value)
    );
  },
  () => say("connected"),
  () => say("disconnected")
);
say("ready " + port);
client.connect();

const subscriptions: (number | null)[] = [];
for await (const line of readline.createInterface({ input: process.stdin })) {
  const [command, arg] = line.trim().split(/\s+/, 2);
  if (command === "topics") {
    subscriptions.push(client.subscribeTopicsOnly([""], true));
    say("ok");
  } else if (command === "watch") {
    subscriptions.push(client.subscribe([arg], true, true, 0.02));
    say("ok");
  } else if (command === "unwatch") {
    const id = subscriptions[Number(arg)];
    if (id === undefined || id === null) {
      say("error no watch " + arg);
      continue;
    }
    client.unsubscribe(id);
    subscriptions[Number(arg)] = null;
    say("ok");
  } else if (command === "quit") {
    break;
  } else if (command) {
    say("error unknown command " + command);
  }
}
client.disconnect();
process.exit(0);
