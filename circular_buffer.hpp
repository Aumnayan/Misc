#pragma once

#include <atomic>
#include <utility>
#include <algorithm>
#include <cstddef>
#include <optional>
#include <cstdint>

#include "memory_abstraction.hpp"

/// 
/// \brief Thread/Multiprocess safe circular buffer.
/// 
/// \note This does not own the shared state. If shared state goes out of scope
///       before the instantiated circular_buffer object, standard out-of-bounds
///       shinanigans will take place.
///
/// The memory_abstraction used will determin whether this is only thread safe or
/// if it is also multi-process safe. 
///
/// The producers and consumers may use the same wrapper, or seperate wrappers
/// referencing the same shared_state. Transferring a role between wrappers requires
/// proper synchronization and refreshing the corresponding cache.
///
/// There can be multiple producers, but there can only be a single consumer 
/// (MPSC). 
/// /note: The above is the goal. It's currently SPSC.
///
template < size_t capacity, typename T > 
class circular_buffer {
private:
  static constexpr size_t CACHE_LINE{ 64 }; ///< std::hardware_destructive_interference_size spelled out for multi-architecture support. 
  static constexpr size_t CAPACITY{ capacity + 1 }; ///< We reserve 1 slot for full determination

public:
  ///
  /// \brief The nessisary running state in order to make a circular buffer work.
  /// \note Aligning them in their own cache lines prevents false sharing between 
  ///       the write/read index.
  ///
  struct shared_state {
    alignas( CACHE_LINE ) std::atomic< size_t > write_idx{ 0 };
    alignas( CACHE_LINE ) std::atomic< size_t > read_idx{ 0 };
    alignas( CACHE_LINE ) T data_[ CAPACITY ]{ };
  };

  explicit circular_buffer() = delete;

  explicit circular_buffer( storage_container< shared_state >& storage) noexcept:
    state( storage.get() ),
    cached_read_idx{ 0 },
    cached_write_idx{ 0 },
    err( 0 )
  {
    if( state == nullptr ) {
      set_status( INVALID_STATE );
      return;
    }

    cached_read_idx = state->read_idx.load( std::memory_order_acquire ); 
    cached_write_idx = state->write_idx.load( std::memory_order_acquire );
  }

  circular_buffer( circular_buffer< capacity, T > &&r ) noexcept:
    state( std::exchange( r.state, nullptr ) ),
    cached_read_idx( std::exchange( r.cached_read_idx, 0 ) ),
    cached_write_idx( std::exchange( r.cached_write_idx, 0 ) ),
    err( r.err.exchange( INVALID_STATE, std::memory_order_relaxed ) )
  { }

  // There is no way to get a valid state pointer in this path.
  circular_buffer( const circular_buffer< capacity, T > &r ) = delete;

  ///
  /// \brief Standard move operator
  /// \todo review the ownership of the state variable. Does this make since when we don't own state?
  /// \todo The copy operator uses this as an excuse to update the cached values. Should we do that here?
  ///
  circular_buffer< capacity, T >& operator=( circular_buffer< capacity, T> &&r ) noexcept
  {
    if( this == &r ) return *this;

    state = std::exchange( r.state, nullptr );
    cached_read_idx = std::exchange( r.cached_read_idx, 0 );
    cached_write_idx = std::exchange( r.cached_write_idx, 0 );
    err.store( r.err.exchange( INVALID_STATE, std::memory_order_relaxed ), std::memory_order_relaxed );

    return *this;
  }

  ///
  /// \brief Deep copy.
  /// \note The chached indecies will not be equivilant. The state of the buffer will be.
  ///
  circular_buffer< capacity, T >& operator=( const circular_buffer< capacity, T> &r )
  {
    if( this == &r ) return *this;

    if( state == nullptr || r.state == nullptr ) {
      set_status( INVALID_STATE );
      return *this;
    }

    if( state != r.state ) {

      std::copy_n( r.state->data_, CAPACITY, state->data_ );
      state->write_idx.store( r.state->write_idx.load( std::memory_order_relaxed ), std::memory_order_relaxed );
      state->read_idx.store( r.state->read_idx.load( std::memory_order_relaxed ), std::memory_order_relaxed );
    
    }

    err.store( r.err.load( std::memory_order_relaxed ), std::memory_order_relaxed );
    cached_read_idx = state->read_idx.load( std::memory_order_relaxed );
    cached_write_idx = state->write_idx.load( std::memory_order_relaxed );

    return *this;
  }

  ~circular_buffer() = default;

  ///
  /// \brief Pretty standard push functionality. 
  /// \todo update this to allow for multiple producers.
  ///
  circular_buffer< capacity, T >& push ( const T& data )
  {
    // Assume valid state. Clear codes and try again
    clear_status( FULL_ON_PUSH | INVALID_STATE );

    if( state == nullptr ) {
      set_status( INVALID_STATE );
      return *this;
    }

    size_t idx = state->write_idx.load( std::memory_order_relaxed );
    size_t comp_idx = ( idx + 1u ) % CAPACITY;

    if( comp_idx == cached_read_idx ) {
      cached_read_idx = state->read_idx.load( std::memory_order_acquire );

      // Fail due to full condition after validating that we really are full.
      if( comp_idx == cached_read_idx ) {
        set_status( FULL_ON_PUSH );
        return *this;
      }
    }

    state->data_[ idx ] = data;
    state->write_idx.store( comp_idx, std::memory_order_release );
    return *this;
  }

  ///
  /// \brief Standard pop. 
  /// \note This should be safe regardless of how many producers we have. 
  ///
  std::optional< T > pop()
  {
    // Assume valid state. Clear codes and try again.
    clear_status( EMPTY_ON_POP | INVALID_STATE ); 

    if( state == nullptr ) {
      set_status( INVALID_STATE );
      return std::nullopt; 
    }

    size_t idx = state->read_idx.load( std::memory_order_relaxed );

    if( idx == cached_write_idx ) {
      cached_write_idx = state->write_idx.load( std::memory_order_acquire );

      // We fail with if we have a valid empty-state. 
      if( idx == cached_write_idx ) {
        set_status( EMPTY_ON_POP );
        return std::nullopt;
      }
    }

    std::optional< T > result( state->data_[ idx ] );
    state->read_idx.store( ( idx + 1u ) % CAPACITY, std::memory_order_release );
    return result;

  }

  ///
  /// Various states that can be set during operation. These are for user use,
  /// the actual system is not checking against these values.
  ///
  static constexpr uint32_t NO_ERROR{ 0 };
  static constexpr uint32_t EMPTY_ON_POP{ 1u << 0 };
  static constexpr uint32_t FULL_ON_PUSH{ 1u << 1 };
  static constexpr uint32_t INVALID_STATE{ 1u << 2 };

  ///
  /// \brief Provides a window into what the system is doing, when appropriate.
  /// \note See above flags.
  ///
  uint32_t get_status() const noexcept
  { 
    return err.load( std::memory_order_relaxed ); 
  }

private:

  shared_state* state;  ///< Memory for the state.

  alignas( CACHE_LINE ) size_t cached_read_idx;   ///< Mechanism so we don't have to look into the atomic as often
  alignas( CACHE_LINE ) size_t cached_write_idx;  ///< Mechanism so we don't have to look into the atomic as often

  alignas( CACHE_LINE ) std::atomic< uint32_t > err{ 0 }; ///< error state when appropriate.

  ///
  /// \brief Helper to set the flag.
  ///
  void set_status( uint32_t code ) noexcept 
  {
    err.fetch_or( code, std::memory_order_relaxed );
  }

  /// 
  /// \brief Helper to clear the flag
  ///
  void clear_status( uint32_t code ) noexcept
  {
    err.fetch_and( ~code, std::memory_order_relaxed );
  }

  static_assert( capacity > 0, "Capacity must be greater then zero." );
  static_assert( CAPACITY > capacity, "Compacity overflow." );
};
