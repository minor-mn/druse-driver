module DruseDriver
  # :nodoc:
  class EndpointPool
    RETRYABLE_COMMANDS = Set{
      "PING", "ECHO", "INFO", "DBSIZE", "TIME",
      "GET", "MGET", "EXISTS", "TTL", "PTTL", "TYPE", "STRLEN",
      "HGET", "HMGET", "HGETALL", "HEXISTS", "HKEYS", "HVALS", "HLEN",
      "SISMEMBER", "SMEMBERS", "SCARD", "SRANDMEMBER",
      "LRANGE", "LLEN", "LINDEX",
      "ZSCORE", "ZCARD", "ZCOUNT", "ZRANK", "ZREVRANK",
      "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE",
      "KEYS", "SCAN", "HSCAN", "SSCAN", "ZSCAN",
      "EVAL_RO", "EVALSHA_RO", "FCALL_RO",
    }

    # Error replies after which the server closes the connection.
    CLOSING_ERRORS = {"ERR max number of clients reached", "ERR Protocol error"}

    private class Slot
      property socket : Socket? = nil
      property generation : UInt64 = 0_u64
    end

    getter url : String
    getter pool_size : Int32
    getter timeout : Time::Span
    getter checkout_timeout : Time::Span
    getter max_waiters : Int32?

    @parsed_url : ParsedUrl
    @pool : Channel(Slot)
    @generation = Atomic(UInt64).new(0_u64)
    @in_use = Atomic(Int32).new(0)
    @waiters = Atomic(Int32).new(0)
    @metrics_mutex = Mutex.new
    @checkout_count : UInt64 = 0_u64
    @timeout_count : UInt64 = 0_u64
    @max_waiters_rejected_count : UInt64 = 0_u64
    @total_wait_time : Time::Span = Time::Span::ZERO
    @max_wait_time : Time::Span = Time::Span::ZERO
    @on_checkout : CheckoutCallback?
    @closed = false

    def initialize(
      @url : String,
      @pool_size : Int32,
      @timeout : Time::Span,
      @checkout_timeout : Time::Span = Client::DEFAULT_CHECKOUT_TIMEOUT,
      @max_waiters : Int32? = pool_size * Client::DEFAULT_MAX_WAITERS_MULTIPLIER,
      @on_checkout : CheckoutCallback? = nil,
    )
      @parsed_url = Url.parse(@url)
      @pool = Channel(Slot).new(@pool_size)
      @pool_size.times { @pool.send(Slot.new) }
    end

    def stats : PoolStats
      in_use = @in_use.get
      waiters = @waiters.get
      available = {@pool_size - in_use, 0}.max
      @metrics_mutex.synchronize do
        PoolStats.new(
          address: address,
          pool_size: @pool_size,
          in_use: in_use,
          available: available,
          waiters: waiters,
          max_waiters: @max_waiters,
          checkout_count: @checkout_count,
          exhausted_count: @timeout_count + @max_waiters_rejected_count,
          timeout_count: @timeout_count,
          max_waiters_rejected_count: @max_waiters_rejected_count,
          total_wait_time: @total_wait_time,
          max_wait_time: @max_wait_time,
        )
      end
    end

    # Endpoint address without credentials, safe for messages and logs.
    def address : String
      case endpoint = @parsed_url.endpoint
      in TcpEndpoint
        host = endpoint.host
        host.includes?(':') ? "[#{host}]:#{endpoint.port}" : "#{host}:#{endpoint.port}"
      in UnixEndpoint
        endpoint.path
      end
    end

    def send_command(args : Array(String)) : Reply
      checkout do |slot|
        if slot.socket && slot.generation != @generation.get
          close_socket(slot)
        end
        was_reused = !slot.socket.nil?
        write_failed = false
        begin
          socket = connect(slot)
          begin
            Protocol.write_command(socket, args)
          rescue ex : IO::Error
            write_failed = true
            raise ex
          end
          Protocol.read_reply(socket)
        rescue ex : IO::Error
          failed_generation = slot.generation
          close_socket(slot)
          if was_reused && !ex.is_a?(IO::TimeoutError)
            advance_generation(failed_generation)
          end
          raise ex unless can_retry?(was_reused, write_failed, ex, args)
          begin
            send_once(slot, args)
          rescue retry_ex : ServerError
            close_socket(slot) if closing_error?(retry_ex)
            raise retry_ex
          rescue retry_ex
            close_socket(slot)
            raise retry_ex
          end
        rescue ex : ServerError
          close_socket(slot) if closing_error?(ex)
          raise ex
        rescue ex
          close_socket(slot)
          raise ex
        end
      end
    end

    def close : Nil
      return if @closed
      @closed = true
      @pool.close
      while slot = @pool.receive?
        close_socket(slot)
      end
    end

    private def checkout(& : Slot -> T) : T forall T
      raise Error.new("redis client is closed") if @closed
      slot, wait_time = acquire_slot
      in_use = @in_use.add(1) + 1
      begin
        if @closed
          raise Error.new("redis client is closed")
        end
        record_checkout(wait_time)
        notify_checkout(wait_time, in_use, @waiters.get, nil)
        yield slot
      ensure
        @in_use.sub(1)
        if @closed
          close_socket(slot)
        else
          begin
            @pool.send(slot)
          rescue Channel::ClosedError
            close_socket(slot)
          end
        end
      end
    end

    private def acquire_slot : {Slot, Time::Span}
      select
      when received = @pool.receive?
        raise Error.new("redis client is closed") unless received
        return {received, Time::Span::ZERO}
      else
      end

      unless try_enter_wait_queue
        in_use = @in_use.get
        waiters = @waiters.get
        record_exhausted(PoolExhaustedError::Reason::MaxWaiters, Time::Span::ZERO)
        notify_checkout(Time::Span::ZERO, in_use, waiters, PoolExhaustedError::Reason::MaxWaiters)
        raise PoolExhaustedError.new(
          "redis connection pool exhausted for #{address} (max_waiters=#{@max_waiters}, in_use=#{in_use}, waiters=#{waiters})",
          reason: PoolExhaustedError::Reason::MaxWaiters,
          address: address,
          wait_time: Time::Span::ZERO,
          in_use: in_use,
          waiters: waiters,
        )
      end

      wait_start = monotonic_now
      slot : Slot? = nil
      timed_out = false
      begin
        select
        when received = @pool.receive?
          raise Error.new("redis client is closed") unless received
          slot = received
        when timeout(@checkout_timeout)
          timed_out = true
        end
      ensure
        @waiters.sub(1)
      end

      wait_time = elapsed_since(wait_start)
      if timed_out
        in_use = @in_use.get
        waiters = @waiters.get
        record_exhausted(PoolExhaustedError::Reason::Timeout, wait_time)
        notify_checkout(wait_time, in_use, waiters, PoolExhaustedError::Reason::Timeout)
        raise PoolExhaustedError.new(
          "redis connection pool checkout timed out after #{@checkout_timeout} for #{address} (in_use=#{in_use}, waiters=#{waiters})",
          reason: PoolExhaustedError::Reason::Timeout,
          address: address,
          wait_time: wait_time,
          in_use: in_use,
          waiters: waiters,
        )
      end

      {slot.not_nil!, wait_time}
    end

    private def try_enter_wait_queue : Bool
      limit = @max_waiters
      unless limit
        @waiters.add(1)
        return true
      end
      loop do
        current = @waiters.get
        return false if current >= limit
        _, swapped = @waiters.compare_and_set(current, current + 1)
        return true if swapped
      end
    end

    private def record_checkout(wait_time : Time::Span) : Nil
      @metrics_mutex.synchronize do
        @checkout_count += 1_u64
        @total_wait_time += wait_time
        @max_wait_time = wait_time if wait_time > @max_wait_time
      end
    end

    private def record_exhausted(reason : PoolExhaustedError::Reason, wait_time : Time::Span) : Nil
      @metrics_mutex.synchronize do
        case reason
        in PoolExhaustedError::Reason::Timeout
          @timeout_count += 1_u64
        in PoolExhaustedError::Reason::MaxWaiters
          @max_waiters_rejected_count += 1_u64
        end
        @total_wait_time += wait_time
        @max_wait_time = wait_time if wait_time > @max_wait_time
      end
    end

    private def notify_checkout(
      wait_time : Time::Span,
      in_use : Int32,
      waiters : Int32,
      exhausted_reason : PoolExhaustedError::Reason?,
    ) : Nil
      return unless callback = @on_checkout
      callback.call(
        CheckoutEvent.new(
          address: address,
          wait_time: wait_time,
          in_use: in_use,
          waiters: waiters,
          pool_size: @pool_size,
          exhausted_reason: exhausted_reason,
        )
      )
    end

    private def monotonic_now
      {% if compare_versions(Crystal::VERSION, "1.15.0") >= 0 %}
        Time.instant
      {% else %}
        Time.monotonic
      {% end %}
    end

    private def elapsed_since(started) : Time::Span
      {% if compare_versions(Crystal::VERSION, "1.15.0") >= 0 %}
        started.elapsed
      {% else %}
        Time.monotonic - started
      {% end %}
    end

    private def can_retry?(was_reused : Bool, write_failed : Bool, ex : IO::Error, args : Array(String)) : Bool
      return false if !was_reused || ex.is_a?(IO::TimeoutError)
      return true if retryable?(args)
      write_failed && ex.os_error == Errno::EPIPE
    end

    private def closing_error?(ex : ServerError) : Bool
      message = ex.message || ""
      CLOSING_ERRORS.any? { |error| message.includes?(error) }
    end

    private def advance_generation(failed_generation : UInt64) : Nil
      @generation.compare_and_set(failed_generation, failed_generation &+ 1_u64)
    end

    private def retryable?(args : Array(String)) : Bool
      cmd = args[0]?
      return false unless cmd
      RETRYABLE_COMMANDS.includes?(cmd.upcase)
    end

    private def send_once(slot : Slot, args : Array(String)) : Reply
      socket = connect(slot)
      Protocol.write_command(socket, args)
      Protocol.read_reply(socket)
    end

    private def close_socket(slot : Slot) : Nil
      if socket = slot.socket
        begin
          socket.close
        rescue IO::Error
        end
      end
      slot.socket = nil
    end

    private def connect(slot : Slot) : Socket
      if existing = slot.socket
        return existing
      end

      generation = @generation.get
      socket = case endpoint = @parsed_url.endpoint
               in TcpEndpoint
                 tcp = TCPSocket.new(endpoint.host, endpoint.port, connect_timeout: @timeout)
                 tcp.tcp_nodelay = true
                 tcp
               in UnixEndpoint
                 UNIXSocket.new(endpoint.path)
               end
      begin
        socket.read_timeout = @timeout
        socket.write_timeout = @timeout
        socket.sync = false

        if auth_args = @parsed_url.auth_args
          Protocol.write_command(socket, auth_args)
          ensure_success(Protocol.read_reply(socket), "AUTH")
        end

        if database = @parsed_url.database
          Protocol.write_command(socket, ["SELECT", database.to_s])
          ensure_success(Protocol.read_reply(socket), "SELECT")
        end

        slot.socket = socket
        slot.generation = generation
        socket
      rescue ex
        begin
          socket.close
        rescue IO::Error
        end
        slot.socket = nil
        raise ex
      end
    end

    private def ensure_success(reply : Reply, operation : String) : Nil
      return if reply.is_a?(String)
      raise Error.new("redis #{operation} failed")
    end
  end
end
