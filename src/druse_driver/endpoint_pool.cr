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

    @parsed_url : ParsedUrl
    @pool : Channel(Slot)
    @generation = Atomic(UInt64).new(0_u64)
    @closed = false

    def initialize(@url : String, @pool_size : Int32, @timeout : Time::Span)
      @parsed_url = Url.parse(@url)
      @pool = Channel(Slot).new(@pool_size)
      @pool_size.times { @pool.send(Slot.new) }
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
      slot = @pool.receive? || raise Error.new("redis client is closed")
      begin
        if @closed
          close_socket(slot)
          raise Error.new("redis client is closed")
        end
        yield slot
      ensure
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
