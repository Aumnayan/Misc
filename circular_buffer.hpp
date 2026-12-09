#pragma once

#include <atomic>
#include <utility>
#include <algorithm>
#include <cstddef>
#include <optional>
#include <cassert>

#include "memory_abstraction.hpp"

// IMPORTANT NOTE: This does not own the shared_state. If shared_state goes out
// of scope before the derived buffer object, you will be using an invalid 
// pointer.
template < size_t capacity, typename T > 
class circular_buffer {
private:
  // 64 == std::hardware_destructive_interference_size. On host. We provide a solid
  // number so it's compatible across processor boundries.
  static constexpr size_t CACHE_LINE{ 64 }; 
  static constexpr size_t CAPACITY{ capacity + 1 };

public:
  struct shared_state {
    alignas( CACHE_LINE ) std::atomic< size_t > write_idx{ 0 };
    alignas( CACHE_LINE ) std::atomic< size_t > read_idx{ 0 };
    alignas( CACHE_LINE ) T data_[ CAPACITY ]{ };
  };

  explicit circular_buffer() = delete;

  explicit circular_buffer( storage_container< shared_state >& storage) noexcept:
    state( storage.get() )
  {
    if( state == nullptr ) return;

    cached_read_idx = state->read_idx.load( std::memory_order_acquire ); 
    cached_write_idx = state->write_idx.load( std::memory_order_acquire );
  }

  circular_buffer( circular_buffer< capacity, T > &&r ) noexcept:
    state( std::exchange( r.state, nullptr ) ),
    cached_read_idx( std::exchange( r.cached_read_idx, 0 ) ),
    cached_write_idx( std::exchange( r.cached_write_idx, 0 ) ) 
  { }

  // There is no way to get a valid state pointer in this path.
  circular_buffer( const circular_buffer< capacity, T > &r ) = delete;

  circular_buffer< capacity, T >& operator=( circular_buffer< capacity, T> &&r ) noexcept
  {
    if( this == &r ) return *this;

    state = std::exchange( r.state, nullptr );
    cached_read_idx = std::exchange( r.cached_read_idx, 0 );
    cached_write_idx = std::exchange( r.cached_write_idx, 0 );

    return *this;
  }

  circular_buffer< capacity, T >& operator=( const circular_buffer< capacity, T> &r )
  {
    if( this == &r || state == r.state ) return *this;

    if( state == nullptr || r.state == nullptr ) return *this;

    std::copy_n( r.state->data_, CAPACITY, state->data_ );
    state->write_idx.store( r.state->write_idx.load( std::memory_order_relaxed ), std::memory_order_relaxed );
    state->read_idx.store( r.state->read_idx.load( std::memory_order_relaxed ), std::memory_order_relaxed );

    cached_read_idx = state->read_idx.load( std::memory_order_relaxed );
    cached_write_idx = state->write_idx.load( std::memory_order_relaxed );

    return *this;
  }

  ~circular_buffer() = default;

  circular_buffer< capacity, T >& push ( const T& data )
  {
    if( state == nullptr ) return *this;

    size_t idx = state->write_idx.load( std::memory_order_relaxed );
    size_t comp_idx = ( idx + 1u ) % CAPACITY;

    if( comp_idx == cached_read_idx ) {
      cached_read_idx = state->read_idx.load( std::memory_order_acquire );

      // Fail due to full condition after validating that we really are full.
      if( comp_idx == cached_read_idx ) {
        return *this;
      }
    }

    state->data_[ idx ] = data;
    state->write_idx.store( comp_idx, std::memory_order_release );
    return *this;
  }

  std::optional< T > pop()
  {
    if( state == nullptr ) return std::nullopt; 

    size_t idx = state->read_idx.load( std::memory_order_relaxed );

    if( idx == cached_write_idx ) {
      cached_write_idx = state->write_idx.load( std::memory_order_acquire );

      // We fail with if we have a valid empty-state. 
      if( idx == cached_write_idx ) {
        return std::nullopt;
      }
    }

    std::optional< T > result( state->data_[ idx ] );
    state->read_idx.store( ( idx + 1u ) % CAPACITY, std::memory_order_release );
    return result;

  }

private:

  shared_state* state;

  alignas( CACHE_LINE ) size_t cached_read_idx;
  alignas( CACHE_LINE ) size_t cached_write_idx; 
 
  static_assert( capacity > 0, "Capacity must be greater then zero." );
  static_assert( CAPACITY > capacity, "Compacity overflow." );
};
