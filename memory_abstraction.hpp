#pragma once

#include <type_traits>
#include <utility>

template < typename T >
class storage_container {
public:
  storage_container() = default;

  T& operator*() noexcept { return *ptr; };
  const T& operator*() const noexcept { return *ptr; }

  T* operator->() noexcept { return ptr; }
  const T* operator->() const noexcept { return ptr; }

  T* get() noexcept { return ptr; }
  const T* get() const noexcept { return ptr; }

  explicit operator bool() const noexcept { return ptr != nullptr; }

  storage_container( storage_container<T>&& ) = delete;
  storage_container<T>& operator=( storage_container<T>&& ) = delete;
  storage_container( const storage_container<T>& ) = delete;
  storage_container<T>& operator=( const storage_container<T>& ) = delete;

  virtual ~storage_container() = default;
protected:
  T* ptr{ nullptr };
};

template < typename T >
class dynamic_storage: public storage_container<T> {
public:
  dynamic_storage() 
  {
    this->ptr = new T{};
  }

  dynamic_storage( dynamic_storage<T> &&r ) noexcept
  {
    *this = std::move( r );
  }

  dynamic_storage( const dynamic_storage<T> &r )
  {
    *this = r;
  }

  dynamic_storage& operator=( dynamic_storage<T> &&r ) noexcept 
  {
    if( this == &r ) return *this;

    delete this->ptr;
    this->ptr = std::exchange( r.ptr, nullptr );

    return *this;
  }

  dynamic_storage<T>& operator=( const dynamic_storage<T> &r )
  {
    if( this == &r ) return *this;

    T* replacement = r.ptr ? new T( *r.ptr): nullptr;

    delete this->ptr;
    this->ptr = replacement;

    return *this;
  }

  ~dynamic_storage() override
  {
    delete this->ptr;
  }
};


