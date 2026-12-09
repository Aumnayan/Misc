#include "circular_buffer.hpp"
#include "memory_abstraction.hpp"

int main( int argc, char *argv[] )
{
  using buffer_t = circular_buffer< 10u, int >;

  dynamic_storage< buffer_t::shared_state > s; 
  buffer_t b( s );
  return 0;
}
