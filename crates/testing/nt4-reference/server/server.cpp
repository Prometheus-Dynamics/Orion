// A reference NT4 server: WPILib's desktop ntcore (2027), standing in for the robot, driven by lines on
// stdin and saying what it sees on stdout, one line each. Built by build.sh.
//
//   nt4-reference-server PORT [PERSIST_FILE]     serves NT4 on 127.0.0.1:PORT, then says `ready PORT`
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
//                                `val NAME TYPE TIME_US SERVER_TIME_US VALUE` (arrays by `|`)
//   clients                      -> `clients N`: connected clients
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
  if (argc < 2) {
    std::fprintf(stderr, "usage: %s PORT [PERSIST_FILE]\n", argv[0]);
    return 2;
  }
  unsigned int port = static_cast<unsigned int>(std::stoul(argv[1]));
  std::string persist = argc > 2 ? argv[2] : "/dev/null";
  auto inst = nt::NetworkTableInstance::Create();
  // Not announced by mDNS.
  inst.StartServer(persist, "127.0.0.1", "", port);
  say("ready " + std::to_string(port));

  std::map<std::string, nt::GenericPublisher> publishers;
  std::vector<std::unique_ptr<nt::MultiSubscriber>> watching;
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
    } else if (command == "watch") {
      std::string prefix;
      words >> prefix;
      std::string_view prefixes[] = {prefix};
      auto subscriber = std::make_unique<nt::MultiSubscriber>(
          inst, prefixes,
          nt::PubSubOptions{.periodic = 0.005, .sendAll = true, .keepDuplicates = true});
      inst.AddListener(
          *subscriber, nt::EventFlags::TOPIC | nt::EventFlags::VALUE_ALL | nt::EventFlags::IMMEDIATE,
          [](const nt::Event& event) {
            if (const auto* info = event.GetTopicInfo()) {
              if (event.flags & nt::EventFlags::PUBLISH) {
                say("ann " + info->name + " " + info->type_str);
              } else if (event.flags & nt::EventFlags::UNPUBLISH) {
                say("unann " + info->name);
              }
            } else if (const auto* data = event.GetValueEventData()) {
              auto info = nt::GetTopicInfo(data->topic);
              say("val " + info.name + " " + info.type_str + " " +
                  std::to_string(micros(data->value.time())) + " " +
                  std::to_string(micros(data->value.server_time())) + " " +
                  render(data->value));
            }
          });
      watching.push_back(std::move(subscriber));
      say("ok");
    } else if (command == "clients") {
      say("clients " + std::to_string(inst.GetConnections().size()));
    } else if (command == "quit") {
      break;
    } else if (!command.empty()) {
      say("error unknown command " + command);
    }
  }
  inst.StopServer();
  nt::NetworkTableInstance::Destroy(inst);
  return 0;
}
