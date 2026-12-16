/*
 * A C program that asks for a topic's history through liborion_c.
 *
 * Usage: history <socket> <reader address> <net|board|old>. A sensor on the board's socket
 * publishes; a reader at <reader address> asks for what was published before it subscribed:
 * by time, by count, and after a cursor, with samples at one time split across the cursor and
 * a cursor from another boot. With "net" the reader is across the network and every sample's
 * flags are checked too; with "board" it reads the ring itself, which carries no marks, and
 * its values are checked. With "old" the board is at protocol level 7, below history: asking
 * for any is ORION_E_VERSION, nothing sent, and asking for none still subscribes. It prints
 * "ok" and exits 0 if everything was as it should be.
 */
#define _POSIX_C_SOURCE 199309L
#include <inttypes.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

#include "orion.h"

#define CHECK(call)                                                                              \
  do {                                                                                           \
    int32_t status_ = (call);                                                                    \
    if (status_ < 0) {                                                                           \
      fprintf(stderr, "line %d: %s: %d: %s\n", __LINE__, #call, status_, orion_last_error());   \
      return 1;                                                                                  \
    }                                                                                            \
  } while (0)

#define FAIL(...)                                                                                \
  do {                                                                                           \
    fprintf(stderr, "line %d: ", __LINE__);                                                      \
    fprintf(stderr, __VA_ARGS__);                                                                \
    fputc('\n', stderr);                                                                         \
    return 1;                                                                                    \
  } while (0)

/* The cursor's layout is fixed: no padding, the same in every compiler. */
_Static_assert(sizeof(OrionCursor) == 24, "OrionCursor is 24 bytes");
_Static_assert(offsetof(OrionCursor, time_ns) == 0, "time_ns at 0");
_Static_assert(offsetof(OrionCursor, boot) == 8, "boot at 8");
_Static_assert(offsetof(OrionCursor, n) == 16, "n at 16");
_Static_assert(offsetof(OrionCursor, reserved) == 20, "reserved at 20");

static int net;

/* The board's clock: the one sample times count on. */
static uint64_t now_ns(void) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (uint64_t)now.tv_sec * 1000000000u + (uint64_t)now.tv_nsec;
}

static int32_t publish(OrionPublisher *level, int64_t value, uint64_t time_ns) {
  return orion_publish(level, 0, time_ns, (const uint8_t *)&value, sizeof value);
}

/*
 * Reads the next sample, waiting up to five seconds: its value and flags. 1 with one, 0 if
 * none came, negative on a failure.
 */
static int32_t next(OrionSubscriber *reading, int64_t *value, int32_t *flags) {
  OrionSample sample;
  uint8_t buffer[8];
  for (int tries = 0; tries < 100; tries++) {
    int32_t found = orion_next(reading, &sample, buffer, sizeof buffer);
    if (found != 0) {
      if (found == 1) {
        memcpy(value, buffer, sizeof *value);
        *flags = orion_flags(reading);
      }
      return found;
    }
    int32_t waited = orion_wait(reading, 50);
    if (waited < 0) {
      return waited;
    }
  }
  return 0;
}

/*
 * Reads `n` samples and checks them against `values`, and, across the network, each one's
 * flags against `history` and the first's against `truncated`.
 */
static int expect(OrionSubscriber *reading, const int64_t *values, int n, int history, int truncated) {
  for (int i = 0; i < n; i++) {
    int64_t value = 0;
    int32_t flags = 0;
    int32_t found = next(reading, &value, &flags);
    CHECK(found);
    if (found == 0) {
      FAIL("sample %d of %d: nothing came, waiting for %" PRId64, i + 1, n, values[i]);
    }
    if (value != values[i]) {
      FAIL("sample %d of %d: %" PRId64 ", expected %" PRId64, i + 1, n, value, values[i]);
    }
    int32_t want = (history ? ORION_HISTORY : 0) | (truncated && i == 0 ? ORION_TRUNCATED : 0);
    if (net && flags != want) {
      FAIL("%" PRId64 ": flags %d, expected %d", value, flags, want);
    }
  }
  return 0;
}

/* Nothing more arrives for a while. */
static int quiet(OrionSubscriber *reading) {
  OrionSample sample;
  uint8_t buffer[8];
  CHECK(orion_wait(reading, 200));
  int32_t found = orion_next(reading, &sample, buffer, sizeof buffer);
  CHECK(found);
  if (found != 0) {
    int64_t value;
    memcpy(&value, buffer, sizeof value);
    FAIL("%" PRId64 " arrived, more than was asked", value);
  }
  return 0;
}

int main(int argc, char **argv) {
  if (argc != 4) {
    fprintf(stderr, "usage: %s <socket> <reader address> <net|board|old>\n", argv[0]);
    return 2;
  }
  net = strcmp(argv[3], "net") == 0;
  CHECK(orion_check_version(ORION_ABI_MAJOR, ORION_ABI_MINOR));

  Orion *sensor = NULL, *dashboard = NULL;
  CHECK(orion_connect(argv[1], "c-sensor", 2000, &sensor));
  CHECK(orion_connect(argv[2], "c-dashboard", 2000, &dashboard));
  const OrionField fields[] = {{.name = "litres", .type = ORION_INT, .unit = "l"}};
  OrionPublisher *level = NULL;
  CHECK(orion_declare(sensor, "c.level", fields, 1, 64, 8, &level));

  if (strcmp(argv[3], "old") == 0) {
    OrionSubscriber *none = NULL;
    OrionCursor from = {0};
    if (orion_subscribe_back(dashboard, "c.level", 10000, 0, NULL, &none) != ORION_E_VERSION)
      FAIL("history by time from a level-7 board: %s", orion_last_error());
    if (strstr(orion_last_error(), "level 8") == NULL) FAIL("words: %s", orion_last_error());
    if (orion_subscribe_back(dashboard, "c.level", 0, 3, NULL, &none) != ORION_E_VERSION)
      FAIL("history by count from a level-7 board: %s", orion_last_error());
    if (orion_subscribe_back(dashboard, "c.level", 0, 0, &from, &none) != ORION_E_VERSION)
      FAIL("history after a cursor from a level-7 board: %s", orion_last_error());
    if (none != NULL) FAIL("a subscriber was given for a refused ask");
    CHECK(orion_subscribe_back(dashboard, "c.level", 0, 0, NULL, &none));
    orion_subscriber_free(none);
    orion_publisher_free(level);
    orion_close(dashboard);
    orion_close(sensor);
    puts("ok");
    return 0;
  }

  /* A minute old, then 1 to 5 now. */
  CHECK(publish(level, 0, now_ns() - 60000000000u));
  for (int64_t value = 1; value <= 5; value++) {
    CHECK(publish(level, value, now_ns()));
  }

  /* The last ten seconds: 1 to 5 from history, the minute-old one passed over; then live. */
  OrionSubscriber *reading = NULL;
  CHECK(orion_subscribe_back(dashboard, "c.level", 10000, 0, NULL, &reading));
  OrionCursor cursor;
  if (orion_cursor(reading, &cursor) != 0) {
    FAIL("a cursor before anything was read");
  }
  const int64_t recent[] = {1, 2, 3, 4, 5};
  if (expect(reading, recent, 5, 1, 0)) {
    return 1;
  }
  CHECK(publish(level, 6, now_ns()));
  const int64_t six[] = {6};
  if (expect(reading, six, 1, 0, 0) || quiet(reading)) {
    return 1;
  }

  /* Three samples at one time, then one later. The reader takes two of the three and stops. */
  uint64_t tie = now_ns();
  for (int64_t value = 7; value <= 9; value++) {
    CHECK(publish(level, value, tie));
  }
  CHECK(publish(level, 10, tie + 1000));
  const int64_t two[] = {7, 8};
  if (expect(reading, two, 2, 0, 0)) {
    return 1;
  }
  if (orion_cursor(reading, &cursor) != 1) {
    FAIL("no cursor after reading");
  }
  if (cursor.time_ns != tie || cursor.n != 2 || cursor.boot == 0 || cursor.reserved != 0) {
    FAIL("cursor %" PRIu64 " %u %" PRIu64 ", expected %" PRIu64 " 2 and a boot", cursor.time_ns,
         cursor.n, cursor.boot, tie);
  }
  /* A program that starts again carries on from its cursor: the third of the three, then the
   * later one, from history; then live. Nothing twice, nothing missing. */
  orion_subscriber_free(reading);
  CHECK(orion_subscribe_back(dashboard, "c.level", 0, 0, &cursor, &reading));
  const int64_t rest[] = {9, 10};
  if (expect(reading, rest, 2, 1, 0)) {
    return 1;
  }
  CHECK(publish(level, 11, now_ns()));
  const int64_t eleven[] = {11};
  if (expect(reading, eleven, 1, 0, 0) || quiet(reading)) {
    return 1;
  }
  orion_subscriber_free(reading);

  /* A cursor from another boot of the board names no place in what it keeps: everything kept
   * is sent, the first marked truncated. */
  OrionCursor other = cursor;
  other.boot ^= 1;
  CHECK(orion_subscribe_back(dashboard, "c.level", 0, 0, &other, &reading));
  const int64_t kept[] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};
  if (expect(reading, kept, 12, 1, 1) || quiet(reading)) {
    return 1;
  }
  orion_subscriber_free(reading);

  if (net) {
    /* A count: the newest of the field, as many as asked. */
    CHECK(orion_subscribe_back(dashboard, "c.level", 0, 3, NULL, &reading));
    const int64_t newest[] = {9, 10, 11};
    if (expect(reading, newest, 3, 1, 0) || quiet(reading)) {
      return 1;
    }
    orion_subscriber_free(reading);
  }

  if (orion_flags(NULL) != 0 || orion_cursor(NULL, &cursor) != ORION_E_ARGUMENT) {
    FAIL("a null subscriber was not refused");
  }
  orion_publisher_free(level);
  orion_close(dashboard);
  orion_close(sensor);
  puts("ok");
  return 0;
}
