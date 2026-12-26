require "socket"
require "uri"

# Druse / Redis-compatible client driver with connection pooling and key-prefix routing.
module DruseDriver
  VERSION = {{ `shards version #{__DIR__}/..`.chomp.stringify }}

  class Error < Exception
  end

  # An error reply (`-ERR ...`) sent by the server.
  class ServerError < Error
  end

  # Raised when a connection cannot be acquired from the pool because either
  # the checkout timeout elapsed or the maximum number of waiting fibers was reached.
  class PoolExhaustedError < Error
    enum Reason
      Timeout
      MaxWaiters
    end

    getter reason : Reason
    getter address : String
    getter wait_time : Time::Span
    getter in_use : Int32
    getter waiters : Int32

    def initialize(
      message : String,
      @reason : Reason,
      @address : String,
      @wait_time : Time::Span,
      @in_use : Int32,
      @waiters : Int32,
    )
      super(message)
    end
  end

  # Point-in-time snapshot of an endpoint pool's utilization and wait metrics.
  record PoolStats,
    address : String,
    pool_size : Int32,
    in_use : Int32,
    available : Int32,
    waiters : Int32,
    max_waiters : Int32?,
    checkout_count : UInt64,
    exhausted_count : UInt64,
    timeout_count : UInt64,
    max_waiters_rejected_count : UInt64,
    total_wait_time : Time::Span,
    max_wait_time : Time::Span

  # Event passed to the optional `on_checkout` callback after each checkout attempt.
  record CheckoutEvent,
    address : String,
    wait_time : Time::Span,
    in_use : Int32,
    waiters : Int32,
    pool_size : Int32,
    exhausted_reason : PoolExhaustedError::Reason? = nil do
    def exhausted? : Bool
      !exhausted_reason.nil?
    end
  end

  alias CheckoutCallback = Proc(CheckoutEvent, Nil)

  alias Reply = String | Int64 | Nil | Array(Reply)
end

require "./druse_driver/url"
require "./druse_driver/protocol"
require "./druse_driver/endpoint_pool"
require "./druse_driver/commands"
require "./druse_driver/client"
