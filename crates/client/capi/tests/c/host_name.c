/*
 * A C program that asks and sets a board's host name through liborion_c.
 *
 * Usage: host_name <socket> <now|old> <default> <said>. With "now" the board answers: the
 * name is asked, set (taken as lowercase), asked again, refused when not one label, and set
 * back, each answer checked against <default> and <said>; a buffer too small says how much it
 * needs. With "old" the board is at protocol level 10: both calls give ORION_E_VERSION and
 * nothing is sent. It prints "ok" and exits 0 if everything was as it should be.
 */
#include <stdio.h>
#include <string.h>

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

/* Whether `got` is the answer wanted: `name`, and the board's own default and words. */
static int is(const OrionHostName *got, const char *name, const char *dflt, const char *said) {
  return strcmp(got->name, name) == 0 && strcmp(got->default_name, dflt) == 0 &&
         strcmp(got->said, said) == 0;
}

int main(int argc, char **argv) {
  if (argc != 5) FAIL("usage: host_name <socket> <now|old> <default> <said>");
  const char *dflt = argv[3], *said = argv[4];
  Orion *orion = NULL;
  CHECK(orion_connect(argv[1], "c-host-name", 10000, &orion));
  OrionHostName got;
  char buffer[512];

  if (strcmp(argv[2], "old") == 0) {
    if (orion_host_name(orion, &got, buffer, sizeof buffer) != ORION_E_VERSION)
      FAIL("asked a level-10 board: %s", orion_last_error());
    if (strstr(orion_last_error(), "level 11") == NULL) FAIL("words: %s", orion_last_error());
    if (orion_set_host_name(orion, "left", &got, buffer, sizeof buffer) != ORION_E_VERSION)
      FAIL("set on a level-10 board: %s", orion_last_error());
    orion_close(orion);
    puts("ok");
    return 0;
  }

  CHECK(orion_host_name(orion, &got, buffer, sizeof buffer));
  if (!is(&got, dflt, dflt, said)) FAIL("asked: %s %s %s", got.name, got.default_name, got.said);

  CHECK(orion_set_host_name(orion, "Left", &got, buffer, sizeof buffer));
  if (!is(&got, "left", dflt, said)) FAIL("set: %s", got.name);
  /* The strings are in the caller's buffer. */
  if (got.name < buffer || got.said >= buffer + sizeof buffer) FAIL("not in the buffer");

  CHECK(orion_host_name(orion, &got, buffer, sizeof buffer));
  if (!is(&got, "left", dflt, said)) FAIL("asked after the set: %s", got.name);

  /* Too small: says how much it needs; the name is as it was. */
  char small[4];
  if (orion_host_name(orion, &got, small, sizeof small) != ORION_E_BUFFER)
    FAIL("a small buffer: %s", orion_last_error());
  if (strstr(orion_last_error(), "needs a buffer of") == NULL) FAIL("words: %s", orion_last_error());

  if (orion_set_host_name(orion, "left.local", &got, buffer, sizeof buffer) != ORION_E_REFUSED)
    FAIL("not one label, taken: %s", orion_last_error());
  if (strstr(orion_last_error(), "is not a host name") == NULL) FAIL("words: %s", orion_last_error());

  if (orion_host_name(NULL, &got, buffer, sizeof buffer) != ORION_E_ARGUMENT) FAIL("a null handle");
  if (orion_host_name(orion, NULL, buffer, sizeof buffer) != ORION_E_ARGUMENT) FAIL("a null out");

  /* Set back, with null and with "". */
  CHECK(orion_set_host_name(orion, NULL, &got, buffer, sizeof buffer));
  if (!is(&got, dflt, dflt, said)) FAIL("set back: %s", got.name);
  CHECK(orion_set_host_name(orion, "right", &got, buffer, sizeof buffer));
  CHECK(orion_set_host_name(orion, "", &got, buffer, sizeof buffer));
  if (!is(&got, dflt, dflt, said)) FAIL("set back with \"\": %s", got.name);

  orion_close(orion);
  puts("ok");
  return 0;
}
