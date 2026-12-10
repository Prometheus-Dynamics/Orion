// A reference NT4 server: WPILib's desktop ntcore (2027), standing in for the robot, driven by lines on
// stdin and saying what it sees on stdout, one line each. Built by build.sh.
//
//   nt4-reference-server [--listen ADDR] PORT [PERSIST_FILE]
//                                serves NT4 on ADDR:PORT (127.0.0.1 unless given), then says
//                                `ready PORT`
//   nt4-reference-server --client HOST PORT
//                                a client of the NT4 server at HOST:PORT instead, as a robot
//                                program of a coprocessor that serves; says `ready PORT` at once
//
// Commands (stdin):
// Every time here is in microseconds on the server's clock, NT4's own unit on the wire. 2027's
// ntcore counts in nanoseconds (2026's in microseconds since 1970): converted at the edge.
//
//   now                          -> `now US`: the server's clock
//   set NAME TYPE VALUE          sets NAME as the server and flushes, as a robot loop does each
//                                time round; TYPE double, double[], string, string[],
//                                int, boolean. Arrays: items split by `|` (`1.5|2|3`, `a|b`). A
//                                string is the rest of the line.
//   setat US NAME TYPE VALUE     the same, stamped US on the server's clock
//   watch PREFIX                 from now on says every topic and value under PREFIX:
//                                `ann NAME TYPE`, `unann NAME`,
//                                `val NAME TYPE TIME_US SERVER_TIME_US ARRIVED_US VALUE` (arrays
//                                by `|`). TIME_US is the value's time, on this side's clock (a
//                                client's ntcore moves it from the server's); ARRIVED_US is
//                                this side's clock as a robot program is told of the value.
//   watchtopic NAME              the same for the one topic NAME, subscribed alone: ntcore gives
//                                a subscriber to one topic a uid of 0 or more, and one to many
//                                (`watch`) a negative one
//   watchall                     the same for every topic: the empty prefix
//   watchtopics PREFIX           announces under PREFIX and no values (`topicsonly`); a `val`
//                                line here is a value the server should not have sent
//   unwatch N                    unsubscribes the Nth watch (from 0, every kind counted in turn)
//   clients                      -> `clients N`: connections (a client: 1 when connected)
//   quit                         stops
// Anything else -> `error ...`. Every reply and event is flushed at once.

#include <cstdio>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <wpi/nt/GenericEntry.hpp>
#include <wpi/nt/Topic.hpp>
#include <wpi/nt/MultiSubscriber.hpp>
#include <wpi/nt/NetworkTableInstance.hpp>
#include <wpi/nt/NetworkTableValue.hpp>
#include <wpi/nt/ntcore_cpp.hpp>

namespace nt = wpi::nt;

namespace {

std::mutex out_lock;

/// ntcore's time (ns) in microseconds, and back.
int64_t micros(int64_t nanos) { return nanos / 1000; }
int64_t nanos(int64_t micros) { return micros * 1000; }

void say(const std::string& line) {
  std::lock_guard<std::mutex> guard{out_lock};
  std::fwrite(line.data(), 1, line.size(), stdout);
  std::fputc('\n', stdout);
  std::fflush(stdout);
}

std::vector<std::string> split(std::string_view text, char by) {
  std::vector<std::string> items;
  if (text.empty()) {
    return items;
  }
  size_t from = 0;
  while (true) {
    size_t at = text.find(by, from);
    items.emplace_back(text.substr(from, at == std::string_view::npos ? text.npos : at - from));
    if (at == std::string_view::npos) {
      return items;
    }
    from = at + 1;
  }
}

std::string number(double value) {
  char buf[64];
  std::snprintf(buf, sizeof buf, "%.17g", value);
  return buf;
}

std::string render(const nt::Value& value) {
  std::string out;
  auto join = [&out](const auto& items, auto each) {
    bool first = true;
    for (const auto& item : items) {
      if (!first) {
        out += '|';
      }
      first = false;
      out += each(item);
    }
  };
  switch (value.type()) {
    case NT_DOUBLE:
      return number(value.GetDouble());
    case NT_FLOAT:
      return number(value.GetFloat());
    case NT_INTEGER:
      return std::to_string(value.GetInteger());
    case NT_BOOLEAN:
      return value.GetBoolean() ? "true" : "false";
    case NT_STRING:
      return std::string{value.GetString()};
    case NT_DOUBLE_ARRAY:
      join(value.GetDoubleArray(), [](double v) { return number(v); });
      return out;
    case NT_STRING_ARRAY:
      join(value.GetStringArray(), [](const std::string& v) { return v; });
      return out;
    case NT_RAW:
      return std::to_string(value.GetRaw().size()) + " bytes";
    default:
      return "?";
  }
}

// Sets NAME to VALUE as TYPE, stamped TIME (0: now), publishing it first if new.
std::string set(nt::NetworkTableInstance& inst,
                std::map<std::string, nt::GenericPublisher>& publishers,
                const std::string& name, const std::string& type,
                const std::string& value, int64_t time) {
  auto found = publishers.find(name);
  if (found == publishers.end()) {
    found = publishers
                .emplace(name, inst.GetTopic(name).GenericPublish(
                                   type, {.sendAll = true, .keepDuplicates = true}))
                .first;
  }
  auto& publisher = found->second;
  bool done = false;
  try {
    if (type == "double") {
      done = publisher.SetDouble(std::stod(value), time);
    } else if (type == "int") {
      done = publisher.SetInteger(std::stoll(value), time);
    } else if (type == "boolean") {
      done = publisher.SetBoolean(value == "true", time);
    } else if (type == "string") {
      done = publisher.SetString(value, time);
    } else if (type == "double[]") {
      std::vector<double> items;
      for (const auto& item : split(value, '|')) {
        items.push_back(std::stod(item));
      }
      done = publisher.SetDoubleArray(items, time);
    } else if (type == "string[]") {
      done = publisher.SetStringArray(split(value, '|'), time);
    } else {
      return "error unknown type " + type;
    }
  } catch (const std::exception& error) {
    return std::string{"error "} + error.what();
  }
  return done ? "ok" : "error not set";
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> args(argv + 1, argv + argc);
  std::string listen = "127.0.0.1";
  std::string server;
  size_t at = 0;
  if (args.size() >= 2 && args[0] == "--listen") {
    listen = args[1];
    at = 2;
  } else if (args.size() >= 2 && args[0] == "--client") {
    server = args[1];
    at = 2;
  }
  if (args.size() <= at) {
    std::fprintf(stderr,
                 "usage: %s [--listen ADDR] PORT [PERSIST_FILE]\n"
                 "       %s --client HOST PORT\n",
                 argv[0], argv[0]);
    return 2;
  }
  unsigned int port = static_cast<unsigned int>(std::stoul(args[at]));
  std::string persist = args.size() > at + 1 ? args[at + 1] : "/dev/null";
  auto inst = nt::NetworkTableInstance::Create();
  if (server.empty()) {
    // Not announced by mDNS.
    inst.StartServer(persist, listen, "", port);
  } else {
    inst.StartClient("nt4-reference");
    inst.SetServer(server, port);
  }
  say("ready " + std::to_string(port));

  std::map<std::string, nt::GenericPublisher> publishers;
  // Each watch in turn: its listener and its subscriber, one kind or the other.
  struct Watch {
    NT_Listener listener = 0;
    std::unique_ptr<nt::MultiSubscriber> many;
    std::unique_ptr<nt::GenericSubscriber> one;
  };
  std::vector<Watch> watches;
  std::string line;
  while (std::getline(std::cin, line)) {
    std::istringstream words{line};
    std::string command;
    words >> command;
    if (command == "now") {
      say("now " + std::to_string(micros(nt::Now())));
    } else if (command == "set" || command == "setat") {
      int64_t time = 0;
      if (command == "setat") {
        words >> time;
        time = nanos(time);
      }
      std::string name, type, value;
      words >> name >> type;
      std::getline(words >> std::ws, value);
      auto said = set(inst, publishers, name, type, value, time);
      // As a robot program's loop does at its end each time round: what was set goes out now,
      // not at the server's next own flush (every 100 ms).
      inst.FlushLocal();
      say(said);
    } else if (command == "watch" || command == "watchtopic" || command == "watchall" ||
               command == "watchtopics") {
      std::string prefix;
      words >> prefix;
      nt::PubSubOptions options{.periodic = 0.005,
                                .sendAll = true,
                                .topicsOnly = command == "watchtopics",
                                .keepDuplicates = true};
      auto on_event = [](const nt::Event& event) {
            if (const auto* info = event.GetTopicInfo()) {
              if (event.flags & nt::EventFlags::PUBLISH) {
                say("ann " + info->name + " " + info->type_str);
              } else if (event.flags & nt::EventFlags::UNPUBLISH) {
                say("unann " + info->name);
              }
            } else if (const auto* data = event.GetValueEventData()) {
              int64_t arrived = micros(nt::Now());
              auto info = nt::GetTopicInfo(data->topic);
              say("val " + info.name + " " + info.type_str + " " +
                  std::to_string(micros(data->value.time())) + " " +
                  std::to_string(micros(data->value.server_time())) + " " +
                  std::to_string(arrived) + " " + render(data->value));
            }
          };
      unsigned int mask =
          nt::EventFlags::TOPIC | nt::EventFlags::VALUE_ALL | nt::EventFlags::IMMEDIATE;
      Watch watch;
      if (command == "watchtopic") {
        watch.one = std::make_unique<nt::GenericSubscriber>(
            inst.GetTopic(prefix).GenericSubscribe(options));
        watch.listener = inst.AddListener(*watch.one, mask, on_event);
      } else {
        std::string_view prefixes[] = {command == "watchall" ? std::string_view{} : prefix};
        watch.many = std::make_unique<nt::MultiSubscriber>(inst, prefixes, options);
        watch.listener = inst.AddListener(*watch.many, mask, on_event);
      }
      watches.push_back(std::move(watch));
      say("ok");
    } else if (command == "unwatch") {
      size_t index = watches.size();
      words >> index;
      if (index >= watches.size() || watches[index].listener == 0) {
        say("error no watch " + std::to_string(index));
        continue;
      }
      nt::NetworkTableInstance::RemoveListener(watches[index].listener);
      watches[index] = Watch{};
      // The unsubscribe goes now, not at the next flush.
      inst.Flush();
      say("ok");
    } else if (command == "clients") {
      say("clients " + std::to_string(inst.GetConnections().size()));
    } else if (command == "quit") {
      break;
    } else if (!command.empty()) {
      say("error unknown command " + command);
    }
  }
  if (server.empty()) {
    inst.StopServer();
  } else {
    inst.StopClient();
  }
  nt::NetworkTableInstance::Destroy(inst);
  return 0;
}
