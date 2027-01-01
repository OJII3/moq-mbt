#include <stdio.h>

void relay_server_flush_stdout(void) {
  fflush(stdout);
}
