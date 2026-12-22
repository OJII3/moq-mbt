#include <stdio.h>

void moq_relay_flush_stdout(void) {
  fflush(stdout);
}
