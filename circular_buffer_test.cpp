#include <gtest/gtest.h>
#include <cstddef>
#include <thread>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include "circular_buffer.hpp"
#include "memory_abstraction.hpp"

class CircularBufferTest : public ::testing::Test {
protected:
  static constexpr size_t CAPACITY{ 10u };

  using buffer_t = circular_buffer< CAPACITY, int >;

  dynamic_storage< buffer_t::shared_state > storage;
  buffer_t buffer{ storage };
};

// Verify that a newly constructed buffer is empty.
TEST_F( CircularBufferTest, InitiallyEmpty )
{
  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );

  EXPECT_FALSE( buffer.pop().has_value() );

  EXPECT_EQ( buffer.get_status(), buffer_t::EMPTY_ON_POP );
}

// Verify that a single element can be pushed and popped.
TEST_F( CircularBufferTest, SingleElement )
{
  buffer.push( 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

// Verify first-in, first-out ordering.
TEST_F( CircularBufferTest, FIFOOrdering )
{
  buffer.push( 10 );
  buffer.push( 20 );
  buffer.push( 30 );

  for( int expected : { 10, 20, 30 } ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

// Verify that the buffer supports its advertised capacity.
TEST_F( CircularBufferTest, FullCapacity )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );

    ASSERT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
  }

  for( size_t i = 0; i < CAPACITY; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, static_cast< int >( i ) );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

// Verify that pushing into a full buffer does not
// overwrite existing data.
TEST_F( CircularBufferTest, RejectPushWhenFull )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  buffer.push( 999 );

  EXPECT_EQ( buffer.get_status(), buffer_t::FULL_ON_PUSH );

  for( size_t i = 0; i < CAPACITY; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, static_cast< int >( i ) );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

// Verify that space becomes available after a pop.
TEST_F( CircularBufferTest, ReuseFreedSpace )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  buffer.push( 999 );

  ASSERT_EQ( buffer.get_status(), buffer_t::FULL_ON_PUSH );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 0 );

  buffer.push( 100 );

  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );

  for( size_t i = 1; i < CAPACITY; ++i ) {
    result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, static_cast< int >( i ) );
  }

  result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 100 );

  EXPECT_FALSE( buffer.pop().has_value() );
}

// Verify that both indices can wrap around while
// the buffer still contains unread data.
TEST_F( CircularBufferTest, Wraparound )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  for( int i = 0; i < 5; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, i );
  }

  for( int i = 10; i < 15; ++i ) {
    buffer.push( i );

    ASSERT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
  }

  for( int i = 5; i < 15; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, i );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

// Verify that the buffer remains usable after repeatedly
// transitioning between empty and full.
TEST_F( CircularBufferTest, RepeatedFillAndDrain )
{
  for( int cycle = 0; cycle < 100; ++cycle ) {
    for( size_t i = 0; i < CAPACITY; ++i ) {
      int value = cycle * static_cast< int >( CAPACITY )
                + static_cast< int >( i );

      buffer.push( value );

      ASSERT_EQ(
        buffer.get_status() & buffer_t::FULL_ON_PUSH,
        buffer_t::NO_ERROR
      );
    }

    for( size_t i = 0; i < CAPACITY; ++i ) {
      int expected = cycle * static_cast< int >( CAPACITY )
                   + static_cast< int >( i );

      auto result = buffer.pop();

      ASSERT_TRUE( result.has_value() );
      EXPECT_EQ( *result, expected );
    }

    EXPECT_FALSE( buffer.pop().has_value() );
  }
}

class CircularBufferConcurrentTest : public ::testing::Test {
protected:

  template < size_t CAPACITY >
  void run_transfer( size_t count )
  {
    using buffer_t = circular_buffer< CAPACITY, size_t >;

    dynamic_storage< typename buffer_t::shared_state > storage;
    buffer_t buffer{ storage };

    std::atomic< bool > start{ false };
    std::atomic< bool > stop{ false };

    size_t produced{ 0 };
    size_t consumed{ 0 };
    size_t mismatches{ 0 };

    std::thread producer( [&]() {

      while( !start.load( std::memory_order_acquire ) ) {
        std::this_thread::yield();
      }

      while( produced < count &&
             !stop.load( std::memory_order_relaxed ) ) {

        buffer.push( produced );

        if( buffer.get_status() & buffer_t::FULL_ON_PUSH ) {
          std::this_thread::yield();
          continue;
        }

        ++produced;
      }
    });

    std::thread consumer( [&]() {

      while( !start.load( std::memory_order_acquire ) ) {
        std::this_thread::yield();
      }

      while( consumed < count &&
             !stop.load( std::memory_order_relaxed ) ) {

        auto result = buffer.pop();

        if( !result.has_value() ) {
          std::this_thread::yield();
          continue;
        }

        if( *result != consumed ) {
          ++mismatches;
        }

        ++consumed;
      }
    });

    start.store( true, std::memory_order_release );

    // Prevent a broken queue from hanging the test indefinitely.
    auto deadline = std::chrono::steady_clock::now()
                  + std::chrono::seconds( 30 );

    std::atomic< bool > finished{ false };

    std::thread watchdog( [&]() {

      while( !finished.load( std::memory_order_acquire ) ) {

        if( std::chrono::steady_clock::now() >= deadline ) {
          stop.store( true, std::memory_order_relaxed );
          return;
        }

        std::this_thread::sleep_for(
          std::chrono::milliseconds( 1 )
        );
      }
    });

    producer.join();
    consumer.join();

    finished.store( true, std::memory_order_release );
    watchdog.join();

    EXPECT_FALSE( stop.load( std::memory_order_relaxed ) )
      << "Concurrent transfer timed out";

    EXPECT_EQ( produced, count );
    EXPECT_EQ( consumed, count );
    EXPECT_EQ( mismatches, 0u );

    EXPECT_FALSE( buffer.pop().has_value() );
  }
};

TEST_F( CircularBufferConcurrentTest, BasicTransfer )
{
  run_transfer< 10u >( 10000u );
}

TEST_F( CircularBufferConcurrentTest, MinimumCapacity )
{
  run_transfer< 1u >( 10000u );
}

TEST_F( CircularBufferConcurrentTest, SmallBufferStress )
{
  run_transfer< 3u >( 100000u );
}

TEST_F( CircularBufferConcurrentTest, LargeBufferTransfer )
{
  run_transfer< 4096u >( 1000000u );
}

TEST_F( CircularBufferConcurrentTest, PowerOfTwoInternalCapacity )
{
  run_transfer< 1023u >( 1000000u );
}

TEST_F( CircularBufferConcurrentTest, NonPowerOfTwoInternalCapacity )
{
  run_transfer< 1000u >( 1000000u );
}

TEST_F( CircularBufferConcurrentTest, RepeatedTransfers )
{
  for( int i = 0; i < 20; ++i ) {
    SCOPED_TRACE( i );

    run_transfer< 10u >( 10000u );
  }
}

TEST_F( CircularBufferTest, EmptyFlagClearsOnSuccessfulPop )
{
  EXPECT_FALSE( buffer.pop().has_value() );
  EXPECT_EQ( buffer.get_status(), buffer_t::EMPTY_ON_POP );

  buffer.push( 42 );

  ASSERT_TRUE( buffer.pop().has_value() );
  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

TEST_F( CircularBufferTest, FullFlagClearsOnSuccessfulPush )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  buffer.push( 999 );

  ASSERT_EQ( buffer.get_status(), buffer_t::FULL_ON_PUSH );
  ASSERT_TRUE( buffer.pop().has_value() );

  buffer.push( 100 );

  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

TEST_F( CircularBufferTest, PushPreservesEmptyFlag )
{
  EXPECT_FALSE( buffer.pop().has_value() );

  buffer.push( 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::EMPTY_ON_POP );
}

TEST_F( CircularBufferTest, PopPreservesFullFlag )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  buffer.push( 999 );

  ASSERT_TRUE( buffer.pop().has_value() );

  EXPECT_EQ( buffer.get_status(), buffer_t::FULL_ON_PUSH );
}

TEST_F( CircularBufferTest, MultipleStatusFlags )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  buffer.push( 999 );

  for( size_t i = 0; i < CAPACITY; ++i ) {
    ASSERT_TRUE( buffer.pop().has_value() );
  }

  EXPECT_FALSE( buffer.pop().has_value() );

  EXPECT_EQ(
    buffer.get_status(),
    buffer_t::FULL_ON_PUSH | buffer_t::EMPTY_ON_POP
  );

  buffer.push( 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::EMPTY_ON_POP );

  ASSERT_TRUE( buffer.pop().has_value() );

  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

TEST_F( CircularBufferTest, RepeatedFailedPop )
{
  for( int i = 0; i < 100; ++i ) {
    EXPECT_FALSE( buffer.pop().has_value() );
    EXPECT_EQ( buffer.get_status(), buffer_t::EMPTY_ON_POP );
  }

  buffer.push( 42 );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

TEST_F( CircularBufferTest, RepeatedFailedPush )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    buffer.push( static_cast< int >( i ) );
  }

  for( int i = 0; i < 100; ++i ) {
    buffer.push( 999 );

    EXPECT_EQ( buffer.get_status(), buffer_t::FULL_ON_PUSH );
  }

  for( size_t i = 0; i < CAPACITY; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, static_cast< int >( i ) );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

class CircularBufferCopyTest : public ::testing::Test {
protected:
  static constexpr size_t CAPACITY{ 10u };

  using buffer_t = circular_buffer< CAPACITY, int >;

  dynamic_storage< buffer_t::shared_state > source_storage;
  dynamic_storage< buffer_t::shared_state > destination_storage;

  buffer_t source{ source_storage };
  buffer_t destination{ destination_storage };
};

TEST_F( CircularBufferCopyTest, CopyEmptyBuffer )
{
  destination.push( 42 );

  destination = source;

  EXPECT_FALSE( destination.pop().has_value() );
  EXPECT_FALSE( source.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyPartiallyFilledBuffer )
{
  source.push( 10 );
  source.push( 20 );
  source.push( 30 );

  destination = source;

  for( int expected : { 10, 20, 30 } ) {
    auto result = destination.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( destination.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyFullBuffer )
{
  for( size_t i = 0; i < CAPACITY; ++i ) {
    source.push( static_cast< int >( i ) );
  }

  destination = source;

  destination.push( 999 );

  EXPECT_EQ(
    destination.get_status(),
    buffer_t::FULL_ON_PUSH
  );

  for( size_t i = 0; i < CAPACITY; ++i ) {
    auto result = destination.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, static_cast< int >( i ) );
  }

  EXPECT_FALSE( destination.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyWrappedBuffer )
{
  for( int i = 0; i < 10; ++i ) {
    source.push( i );
  }

  for( int i = 0; i < 5; ++i ) {
    ASSERT_TRUE( source.pop().has_value() );
  }

  for( int i = 10; i < 15; ++i ) {
    source.push( i );
  }

  destination = source;

  for( int i = 5; i < 15; ++i ) {
    auto result = destination.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, i );
  }

  EXPECT_FALSE( destination.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyOverExistingData )
{
  destination.push( 100 );
  destination.push( 200 );
  destination.push( 300 );

  source.push( 42 );

  destination = source;

  auto result = destination.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );

  EXPECT_FALSE( destination.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyIndependence )
{
  source.push( 10 );
  source.push( 20 );

  destination = source;

  source.push( 30 );
  destination.push( 40 );

  for( int expected : { 10, 20, 30 } ) {
    auto result = source.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  for( int expected : { 10, 20, 40 } ) {
    auto result = destination.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( source.pop().has_value() );
  EXPECT_FALSE( destination.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyStatusFlags )
{
  EXPECT_FALSE( source.pop().has_value() );

  destination = source;

  EXPECT_EQ(
    destination.get_status(),
    source.get_status()
  );
}

TEST_F( CircularBufferCopyTest, SelfCopyAssignment )
{
  source.push( 42 );

  auto& self = source;

  source = self;

  auto result = source.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferCopyTest, CopySameBackingStorage )
{
  source.push( 42 );

  buffer_t alias{ source_storage };

  alias = source;

  auto result = alias.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );

  EXPECT_FALSE( source.pop().has_value() );
}

TEST_F( CircularBufferCopyTest, CopyInvalidSource )
{
  buffer_t moved{ std::move( source ) };

  destination.push( 42 );

  destination = source;

  EXPECT_TRUE(
    destination.get_status() & buffer_t::INVALID_STATE
  );

  auto result = destination.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferCopyTest, CopyInvalidDestination )
{
  buffer_t moved{ std::move( destination ) };

  source.push( 42 );

  destination = source;

  EXPECT_TRUE(
    destination.get_status() & buffer_t::INVALID_STATE
  );

  EXPECT_FALSE( destination.pop().has_value() );

  auto result = source.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferCopyTest, CopyPreservesStorageAssociation )
{
  source.push( 42 );

  destination = source;

  // A new wrapper attached to the original destination
  // storage should see the copied contents.
  buffer_t observer{ destination_storage };

  auto result = observer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferTest, MoveConstruction )
{
  buffer.push( 42 );

  buffer_t moved{ std::move( buffer ) };

  auto result = moved.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::INVALID_STATE );
}

TEST_F( CircularBufferTest, MoveAssignment )
{
  dynamic_storage< buffer_t::shared_state > other_storage;
  buffer_t other{ other_storage };

  buffer.push( 42 );
  other.push( 999 );

  other = std::move( buffer );

  auto result = other.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );

  EXPECT_FALSE( other.pop().has_value() );
  EXPECT_EQ( buffer.get_status(), buffer_t::INVALID_STATE );
}

TEST_F( CircularBufferTest, MoveWrappedBuffer )
{
  for( int i = 0; i < 10; ++i ) {
    buffer.push( i );
  }

  for( int i = 0; i < 5; ++i ) {
    ASSERT_TRUE( buffer.pop().has_value() );
  }

  for( int i = 10; i < 15; ++i ) {
    buffer.push( i );
  }

  buffer_t moved{ std::move( buffer ) };

  for( int i = 5; i < 15; ++i ) {
    auto result = moved.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, i );
  }

  EXPECT_FALSE( moved.pop().has_value() );
}

TEST_F( CircularBufferTest, MoveStatusFlags )
{
  EXPECT_FALSE( buffer.pop().has_value() );

  buffer_t moved{ std::move( buffer ) };

  EXPECT_EQ( moved.get_status(), buffer_t::EMPTY_ON_POP );
  EXPECT_EQ( buffer.get_status(), buffer_t::INVALID_STATE );
}

TEST_F( CircularBufferTest, SelfMoveAssignment )
{
  buffer.push( 42 );

  auto& self = buffer;

  buffer = std::move( self );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferTest, MovedFromPush )
{
  buffer_t moved{ std::move( buffer ) };

  buffer.push( 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::INVALID_STATE );
  EXPECT_FALSE( moved.pop().has_value() );
}

TEST_F( CircularBufferTest, MovedFromPop )
{
  buffer.push( 42 );

  buffer_t moved{ std::move( buffer ) };

  EXPECT_FALSE( buffer.pop().has_value() );
  EXPECT_EQ( buffer.get_status(), buffer_t::INVALID_STATE );

  auto result = moved.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferTest, ReuseMovedFromBuffer )
{
  buffer.push( 42 );

  buffer_t moved{ std::move( buffer ) };

  buffer = std::move( moved );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );

  EXPECT_EQ( buffer.get_status(), buffer_t::NO_ERROR );
}

TEST_F( CircularBufferTest, MovePreservesOldDestinationStorage )
{
  dynamic_storage< buffer_t::shared_state > other_storage;
  buffer_t other{ other_storage };

  other.push( 999 );
  buffer.push( 42 );

  other = std::move( buffer );

  buffer_t observer{ other_storage };

  auto result = observer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 999 );

  result = other.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferTest, MoveInvalidBuffer )
{
  buffer_t first{ std::move( buffer ) };
  buffer_t second{ std::move( buffer ) };

  EXPECT_EQ( second.get_status(), buffer_t::INVALID_STATE );
  EXPECT_FALSE( second.pop().has_value() );

  second.push( 42 );

  EXPECT_EQ( second.get_status(), buffer_t::INVALID_STATE );
}

TEST_F( CircularBufferTest, AttachToEmptyStorage )
{
  buffer_t attached{ storage };

  EXPECT_EQ( attached.get_status(), buffer_t::NO_ERROR );
  EXPECT_FALSE( attached.pop().has_value() );
}

TEST_F( CircularBufferTest, AttachToPopulatedStorage )
{
  buffer.push( 10 );
  buffer.push( 20 );

  buffer_t attached{ storage };

  for( int expected : { 10, 20 } ) {
    auto result = attached.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( attached.pop().has_value() );
}

TEST_F( CircularBufferTest, DestroyAndReattach )
{
  dynamic_storage< buffer_t::shared_state > backing;

  {
    buffer_t first{ backing };

    first.push( 10 );
    first.push( 20 );
  }

  {
    buffer_t second{ backing };

    for( int expected : { 10, 20 } ) {
      auto result = second.pop();

      ASSERT_TRUE( result.has_value() );
      EXPECT_EQ( *result, expected );
    }

    EXPECT_FALSE( second.pop().has_value() );
  }
}

TEST_F( CircularBufferTest, StorageSurvivesBufferDestruction )
{
  dynamic_storage< buffer_t::shared_state > backing;

  auto* original = backing.get();

  {
    buffer_t temporary{ backing };

    temporary.push( 42 );
  }

  ASSERT_EQ( backing.get(), original );

  buffer_t attached{ backing };

  auto result = attached.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( *result, 42 );
}

TEST_F( CircularBufferTest, SeparateProducerConsumerWrappers )
{
  buffer_t producer{ storage };
  buffer_t consumer{ storage };

  for( int i = 0; i < 1000; ++i ) {
    producer.push( i );

    ASSERT_EQ( producer.get_status(), buffer_t::NO_ERROR );

    auto result = consumer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, i );
  }
}

TEST_F( CircularBufferTest, NullStorage )
{
  dynamic_storage< buffer_t::shared_state > original;

  // Moving the storage leaves the original with a null pointer.
  auto owner = std::move( original );

  ASSERT_EQ( original.get(), nullptr );

  buffer_t invalid{ original };

  EXPECT_EQ( invalid.get_status(), buffer_t::INVALID_STATE );

  invalid.push( 42 );

  EXPECT_EQ( invalid.get_status(), buffer_t::INVALID_STATE );

  EXPECT_FALSE( invalid.pop().has_value() );
  EXPECT_EQ( invalid.get_status(), buffer_t::INVALID_STATE );
}

TEST_F( CircularBufferTest, IndependentWrapperStatusFlags )
{
  buffer_t producer{ storage };
  buffer_t consumer{ storage };

  EXPECT_FALSE( consumer.pop().has_value() );

  EXPECT_EQ( consumer.get_status(), buffer_t::EMPTY_ON_POP );
  EXPECT_EQ( producer.get_status(), buffer_t::NO_ERROR );
}

template < size_t CAPACITY >
void test_capacity_boundary()
{
  using buffer_t = circular_buffer< CAPACITY, size_t >;

  dynamic_storage< typename buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  for( size_t cycle = 0; cycle < 3; ++cycle ) {

    for( size_t i = 0; i < CAPACITY; ++i ) {
      buffer.push( i );

      ASSERT_EQ(
        buffer.get_status() & buffer_t::FULL_ON_PUSH,
        buffer_t::NO_ERROR
      );
    }

    buffer.push( CAPACITY );

    ASSERT_TRUE(
      buffer.get_status() & buffer_t::FULL_ON_PUSH
    );

    for( size_t i = 0; i < CAPACITY; ++i ) {
      auto result = buffer.pop();

      ASSERT_TRUE( result.has_value() );
      EXPECT_EQ( *result, i );
    }

    EXPECT_FALSE( buffer.pop().has_value() );
  }
}

TEST( CircularBufferBoundaryTest, CapacityOfOne )
{
  test_capacity_boundary< 1u >();
}

TEST( CircularBufferBoundaryTest, CapacityOfTwo )
{
  test_capacity_boundary< 2u >();
}

TEST( CircularBufferBoundaryTest, LargeCapacity )
{
  test_capacity_boundary< 65536u >();
}

TEST( CircularBufferBoundaryTest, IntegerBoundaryValues )
{
  using buffer_t = circular_buffer< 10u, int >;

  dynamic_storage< buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  const int values[] = {
    0,
    -1,
    1,
    std::numeric_limits< int >::min(),
    std::numeric_limits< int >::max()
  };

  for( int value : values ) {
    buffer.push( value );
  }

  for( int expected : values ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

struct test_payload {
  uint64_t sequence{ 0 };
  uint64_t checksum{ 0 };
  std::array< uint8_t, 128 > data{};
};

static test_payload make_payload( uint64_t sequence )
{
  test_payload payload;

  payload.sequence = sequence;

  for( size_t i = 0; i < payload.data.size(); ++i ) {
    payload.data[ i ] =
      static_cast< uint8_t >( sequence + i );

    payload.checksum += payload.data[ i ];
  }

  return payload;
}

static bool payload_matches(
  const test_payload& actual,
  uint64_t sequence )
{
  const auto expected = make_payload( sequence );

  return actual.sequence == expected.sequence &&
         actual.checksum == expected.checksum &&
         actual.data == expected.data;
}

TEST( CircularBufferTypeTest, StructPayload )
{
  using buffer_t = circular_buffer< 10u, test_payload >;

  dynamic_storage< buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  for( uint64_t i = 0; i < 10; ++i ) {
    buffer.push( make_payload( i ) );
  }

  for( uint64_t i = 0; i < 10; ++i ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_TRUE( payload_matches( *result, i ) );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

TEST( CircularBufferTypeTest, StringPayload )
{
  using buffer_t = circular_buffer< 10u, std::string >;

  dynamic_storage< buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  const std::string values[] = {
    "",
    "Hello",
    "Circular Buffer",
    std::string( 4096, 'A' )
  };

  for( const auto& value : values ) {
    buffer.push( value );
  }

  for( const auto& expected : values ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, expected );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

using interface_test_t = circular_buffer< 10u, int >;

static_assert(
  !std::is_default_constructible_v< interface_test_t >
);

static_assert(
  !std::is_copy_constructible_v< interface_test_t >
);

static_assert(
  std::is_copy_assignable_v< interface_test_t >
);

static_assert(
  std::is_move_constructible_v< interface_test_t >
);

static_assert(
  std::is_move_assignable_v< interface_test_t >
);

static_assert(
  std::is_nothrow_move_constructible_v< interface_test_t >
);

static_assert(
  std::is_nothrow_move_assignable_v< interface_test_t >
);

static_assert(
  std::is_constructible_v<
    interface_test_t,
    storage_container< interface_test_t::shared_state >&
  >
);

struct throwing_payload {
  int value{ 0 };

  inline static bool throw_on_copy{ false };
  inline static bool throw_on_assignment{ false };

  throwing_payload() = default;

  explicit throwing_payload( int v ):
    value{ v }
  { }

  throwing_payload( const throwing_payload& r )
  {
    if( throw_on_copy ) {
      throw std::runtime_error( "Copy construction failed" );
    }

    value = r.value;
  }

  throwing_payload( throwing_payload&& ) noexcept = default;

  throwing_payload& operator=( const throwing_payload& r )
  {
    if( throw_on_assignment ) {
      throw std::runtime_error( "Copy assignment failed" );
    }

    value = r.value;

    return *this;
  }

  throwing_payload& operator=( throwing_payload&& ) noexcept
    = default;
};

class CircularBufferExceptionTest : public ::testing::Test {
protected:
  using buffer_t = circular_buffer< 10u, throwing_payload >;

  dynamic_storage< buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  void SetUp() override
  {
    throwing_payload::throw_on_copy = false;
    throwing_payload::throw_on_assignment = false;
  }

  void TearDown() override
  {
    throwing_payload::throw_on_copy = false;
    throwing_payload::throw_on_assignment = false;
  }
};

TEST_F( CircularBufferExceptionTest, FailedPushDoesNotPublish )
{
  throwing_payload payload{ 42 };

  throwing_payload::throw_on_assignment = true;

  EXPECT_THROW(
    buffer.push( payload ),
    std::runtime_error
  );

  throwing_payload::throw_on_assignment = false;

  EXPECT_FALSE( buffer.pop().has_value() );

  buffer.push( payload );

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( result->value, 42 );
}

TEST_F( CircularBufferExceptionTest, FailedPopDoesNotConsume )
{
  buffer.push( throwing_payload{ 42 } );

  throwing_payload::throw_on_copy = true;

  EXPECT_THROW(
    buffer.pop(),
    std::runtime_error
  );

  throwing_payload::throw_on_copy = false;

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( result->value, 42 );

  EXPECT_FALSE( buffer.pop().has_value() );
}

TEST_F( CircularBufferExceptionTest, FailedPushPreservesExistingData )
{
  buffer.push( throwing_payload{ 10 } );
  buffer.push( throwing_payload{ 20 } );

  throwing_payload::throw_on_assignment = true;

  EXPECT_THROW(
    buffer.push( throwing_payload{ 30 } ),
    std::runtime_error
  );

  throwing_payload::throw_on_assignment = false;

  for( int expected : { 10, 20 } ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( result->value, expected );
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

TEST_F( CircularBufferExceptionTest, FailedBufferCopyPropagatesException )
{
  dynamic_storage< buffer_t::shared_state > other_storage;
  buffer_t other{ other_storage };

  buffer.push( throwing_payload{ 42 } );

  throwing_payload::throw_on_assignment = true;

  EXPECT_THROW(
    other = buffer,
    std::runtime_error
  );

  throwing_payload::throw_on_assignment = false;

  auto result = buffer.pop();

  ASSERT_TRUE( result.has_value() );
  EXPECT_EQ( result->value, 42 );
}

template < size_t CAPACITY >
void test_reference_model(
  size_t operations,
  uint32_t seed )
{
  using buffer_t = circular_buffer< CAPACITY, int >;

  dynamic_storage< typename buffer_t::shared_state > storage;
  buffer_t buffer{ storage };

  std::deque< int > reference;

  std::mt19937 generator{ seed };

  uint32_t expected_status{ buffer_t::NO_ERROR };

  for( size_t i = 0; i < operations; ++i ) {

    SCOPED_TRACE(
      ::testing::Message()
        << "Seed: " << seed
        << ", operation: " << i
        << ", capacity: " << CAPACITY
    );

    if( generator() % 2u == 0u ) {

      int value = static_cast< int >(
        generator() % 1000000u
      );

      expected_status &= ~(
        buffer_t::FULL_ON_PUSH |
        buffer_t::INVALID_STATE
      );

      if( reference.size() == CAPACITY ) {
        expected_status |= buffer_t::FULL_ON_PUSH;
      }
      else {
        reference.push_back( value );
      }

      buffer.push( value );
    }
    else {

      expected_status &= ~(
        buffer_t::EMPTY_ON_POP |
        buffer_t::INVALID_STATE
      );

      auto result = buffer.pop();

      if( reference.empty() ) {
        expected_status |= buffer_t::EMPTY_ON_POP;

        ASSERT_FALSE( result.has_value() );
      }
      else {
        ASSERT_TRUE( result.has_value() );
        ASSERT_EQ( *result, reference.front() );

        reference.pop_front();
      }
    }

    ASSERT_EQ( buffer.get_status(), expected_status );
  }

  while( !reference.empty() ) {
    auto result = buffer.pop();

    ASSERT_TRUE( result.has_value() );
    EXPECT_EQ( *result, reference.front() );

    reference.pop_front();
  }

  EXPECT_FALSE( buffer.pop().has_value() );
}

TEST( CircularBufferRandomTest, MinimumCapacity )
{
  test_reference_model< 1u >( 100000u, 42u );
}

TEST( CircularBufferRandomTest, SmallCapacity )
{
  test_reference_model< 3u >( 100000u, 42u );
}

TEST( CircularBufferRandomTest, NormalCapacity )
{
  test_reference_model< 10u >( 1000000u, 42u );
}

TEST( CircularBufferRandomTest, LargeCapacity )
{
  test_reference_model< 1023u >( 1000000u, 42u );
}

TEST( CircularBufferRandomTest, MultipleSeeds )
{
  for( uint32_t seed = 0; seed < 10; ++seed ) {
    test_reference_model< 10u >( 100000u, seed );
  }
}

class CircularBufferAdvancedConcurrentTest
  : public ::testing::Test {

protected:

  enum class scheduling {
    continuous,
    slow_producer,
    slow_consumer,
    burst_producer,
    burst_consumer,
    randomized
  };

  template < size_t CAPACITY >
  void run_payload_transfer(
    size_t count,
    bool separate_wrappers,
    scheduling mode,
    bool poll_status = false )
  {
    using buffer_t =
      circular_buffer< CAPACITY, test_payload >;

    dynamic_storage< typename buffer_t::shared_state > storage;

    buffer_t producer_buffer{ storage };
    buffer_t consumer_buffer{ storage };

    buffer_t& consumer_queue = separate_wrappers
      ? consumer_buffer
      : producer_buffer;

    std::atomic< bool > start{ false };
    std::atomic< bool > stop{ false };
    std::atomic< bool > producer_done{ false };
    std::atomic< bool > consumer_done{ false };

    size_t produced{ 0 };
    size_t consumed{ 0 };
    size_t mismatches{ 0 };

    size_t full_retries{ 0 };
    size_t empty_retries{ 0 };
    size_t invalid_statuses{ 0 };

    const uint32_t valid_status_mask =
      buffer_t::EMPTY_ON_POP |
      buffer_t::FULL_ON_PUSH;

    auto wait_for_start = [&]() {
      while( !start.load( std::memory_order_acquire ) ) {
        std::this_thread::yield();
      }
    };

    std::thread producer( [&]() {

      std::mt19937 generator{ 123u };

      wait_for_start();

      while( produced < count &&
             !stop.load( std::memory_order_relaxed ) ) {

        producer_buffer.push( make_payload( produced ) );

        if( producer_buffer.get_status() &
            buffer_t::FULL_ON_PUSH ) {

          ++full_retries;

          std::this_thread::yield();
          continue;
        }

        ++produced;

        if( mode == scheduling::slow_producer ) {
          std::this_thread::sleep_for(
            std::chrono::microseconds( 10 )
          );
        }
        else if( mode == scheduling::burst_producer &&
                 produced % 32u == 0u ) {
          std::this_thread::sleep_for(
            std::chrono::microseconds( 100 )
          );
        }
        else if( mode == scheduling::randomized &&
                 generator() % 8u == 0u ) {
          std::this_thread::yield();
        }
      }

      producer_done.store(
        true,
        std::memory_order_release
      );
    });

    std::thread consumer( [&]() {

      std::mt19937 generator{ 456u };

      wait_for_start();

      while( consumed < count &&
             !stop.load( std::memory_order_relaxed ) ) {

        auto result = consumer_queue.pop();

        if( !result.has_value() ) {
          ++empty_retries;

          std::this_thread::yield();
          continue;
        }

        if( !payload_matches( *result, consumed ) ) {
          ++mismatches;
        }

        ++consumed;

        if( mode == scheduling::slow_consumer ) {
          std::this_thread::sleep_for(
            std::chrono::microseconds( 10 )
          );
        }
        else if( mode == scheduling::burst_consumer &&
                 consumed % 32u == 0u ) {
          std::this_thread::sleep_for(
            std::chrono::microseconds( 100 )
          );
        }
        else if( mode == scheduling::randomized &&
                 generator() % 8u == 0u ) {
          std::this_thread::yield();
        }
      }

      consumer_done.store(
        true,
        std::memory_order_release
      );
    });

    std::thread observer;

    if( poll_status ) {
      observer = std::thread( [&]() {

        wait_for_start();

        while(
          !stop.load( std::memory_order_relaxed ) &&
          (
            !producer_done.load( std::memory_order_acquire ) ||
            !consumer_done.load( std::memory_order_acquire )
          )
        ) {
          uint32_t producer_status =
            producer_buffer.get_status();

          uint32_t consumer_status =
            consumer_queue.get_status();

          if( producer_status & ~valid_status_mask ) {
            ++invalid_statuses;
          }

          if( consumer_status & ~valid_status_mask ) {
            ++invalid_statuses;
          }

          std::this_thread::yield();
        }
      });
    }

    const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::seconds( 60 );

    start.store( true, std::memory_order_release );

    while(
      !producer_done.load( std::memory_order_acquire ) ||
      !consumer_done.load( std::memory_order_acquire )
    ) {
      if( std::chrono::steady_clock::now() >= deadline ) {
        stop.store( true, std::memory_order_relaxed );
        break;
      }

      std::this_thread::sleep_for(
        std::chrono::milliseconds( 1 )
      );
    }

    producer.join();
    consumer.join();

    if( observer.joinable() ) {
      observer.join();
    }

    EXPECT_FALSE( stop.load( std::memory_order_relaxed ) )
      << "Concurrent payload transfer timed out";

    EXPECT_EQ( produced, count );
    EXPECT_EQ( consumed, count );
    EXPECT_EQ( mismatches, 0u );
    EXPECT_EQ( invalid_statuses, 0u );

    EXPECT_FALSE( consumer_queue.pop().has_value() );

    RecordProperty(
      "full_retries",
      std::to_string( full_retries )
    );

    RecordProperty(
      "empty_retries",
      std::to_string( empty_retries )
    );
  }
};

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  ConcurrentLargePayload )
{
  run_payload_transfer< 10u >(
    100000u,
    false,
    scheduling::continuous
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  SeparateWrapperConcurrentTransfer )
{
  run_payload_transfer< 10u >(
    100000u,
    true,
    scheduling::continuous
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  SeparateWrappersMinimumCapacity )
{
  run_payload_transfer< 1u >(
    100000u,
    true,
    scheduling::continuous
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  SlowProducer )
{
  run_payload_transfer< 10u >(
    10000u,
    false,
    scheduling::slow_producer
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  SlowConsumer )
{
  run_payload_transfer< 10u >(
    10000u,
    false,
    scheduling::slow_consumer
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  BurstProducer )
{
  run_payload_transfer< 10u >(
    100000u,
    true,
    scheduling::burst_producer
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  BurstConsumer )
{
  run_payload_transfer< 10u >(
    100000u,
    true,
    scheduling::burst_consumer
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  RandomizedYield )
{
  run_payload_transfer< 3u >(
    100000u,
    true,
    scheduling::randomized
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  ConcurrentStatusPolling )
{
  run_payload_transfer< 10u >(
    100000u,
    false,
    scheduling::randomized,
    true
  );
}

TEST_F(
  CircularBufferAdvancedConcurrentTest,
  SeparateWrapperStatusPolling )
{
  run_payload_transfer< 10u >(
    100000u,
    true,
    scheduling::randomized,
    true
  );
}
