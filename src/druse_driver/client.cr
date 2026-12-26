module DruseDriver
  class Client
    include Commands

    DEFAULT_POOL_SIZE              = 8
    DEFAULT_TIMEOUT                = 5.seconds
    DEFAULT_CHECKOUT_TIMEOUT       = 1.second
    DEFAULT_MAX_WAITERS_MULTIPLIER =   4
    BATCH_SIZE                     = 200

    getter url : String
    getter pool_size : Int32
    getter timeout : Time::Span
    getter checkout_timeout : Time::Span
    getter max_waiters : Int32?

    @default_pool : EndpointPool
    @prefix_pools : Array({String, EndpointPool})
    @all_pools : Array(EndpointPool)

    def self.parse_url(url : String) : ParsedUrl
      Url.parse(url)
    end

    def initialize(
      @url : String,
      @pool_size : Int32 = DEFAULT_POOL_SIZE,
      @timeout : Time::Span = DEFAULT_TIMEOUT,
      prefix_urls : Hash(String, String) = {} of String => String,
      @checkout_timeout : Time::Span = DEFAULT_CHECKOUT_TIMEOUT,
      @max_waiters : Int32? = pool_size * DEFAULT_MAX_WAITERS_MULTIPLIER,
      on_checkout : CheckoutCallback? = nil,
    )
      raise ArgumentError.new("pool_size must be positive") unless @pool_size > 0
      raise ArgumentError.new("timeout must be positive") unless @timeout > Time::Span::ZERO
      raise ArgumentError.new("checkout_timeout must be positive") unless @checkout_timeout > Time::Span::ZERO
      if (mw = @max_waiters) && mw < 0
        raise ArgumentError.new("max_waiters must be non-negative")
      end

      @default_pool = EndpointPool.new(
        @url,
        @pool_size,
        @timeout,
        checkout_timeout: @checkout_timeout,
        max_waiters: @max_waiters,
        on_checkout: on_checkout,
      )

      pools_by_url = {@url => @default_pool}
      routes = [] of {String, EndpointPool}
      prefix_urls.each do |prefix, target_url|
        raise ArgumentError.new("prefix must not be empty") if prefix.empty?
        pool = pools_by_url[target_url]? || begin
          created = EndpointPool.new(
            target_url,
            @pool_size,
            @timeout,
            checkout_timeout: @checkout_timeout,
            max_waiters: @max_waiters,
            on_checkout: on_checkout,
          )
          pools_by_url[target_url] = created
          created
        end
        routes << {prefix, pool}
      end
      routes.sort_by! { |(prefix, _)| -prefix.bytesize }
      @prefix_pools = routes
      @all_pools = pools_by_url.values
    end

    def command(*args : String) : Reply
      command(args.to_a)
    end

    def command(args : Array(String)) : Reply
      pool_for_command(args).send_command(args)
    end

    def ping_for_key(key : String) : Reply
      pool_for_key(key).send_command(["PING"])
    end

    def ping_all! : Nil
      @all_pools.each do |pool|
        unless pool.send_command(["PING"]) == "PONG"
          raise Error.new("redis PING failed for #{pool.address}")
        end
      end
    end

    # Returns `false` when any endpoint is unreachable or does not answer `PONG`.
    def ping_all? : Bool
      @all_pools.all? { |pool| pool.send_command(["PING"]) == "PONG" }
    rescue Error | IO::Error
      false
    end

    def mget(keys : Enumerable(String)) : Array(String?)
      all_keys = keys.to_a
      return [] of String? if all_keys.empty?

      if @prefix_pools.empty?
        return mget_from_pool(@default_pool, all_keys)
      end

      first_pool = pool_for_key(all_keys[0])
      if all_keys.all? { |k| pool_for_key(k) == first_pool }
        return mget_from_pool(first_pool, all_keys)
      end

      grouped = Hash(EndpointPool, Array({Int32, String})).new { |h, k| h[k] = [] of {Int32, String} }
      all_keys.each_with_index do |key, idx|
        grouped[pool_for_key(key)] << {idx, key}
      end

      results = Array(String?).new(all_keys.size, nil)
      grouped.each do |pool, indexed_keys|
        values = mget_from_pool(pool, indexed_keys.map(&.[1]))
        indexed_keys.each_with_index do |(orig_idx, _), i|
          results[orig_idx] = values[i]
        end
      end
      results
    end

    def del(keys : Enumerable(String)) : Nil
      all_keys = keys.to_a
      return if all_keys.empty?

      if @prefix_pools.empty?
        del_from_pool(@default_pool, all_keys)
        return
      end

      grouped = Hash(EndpointPool, Array(String)).new { |h, k| h[k] = [] of String }
      all_keys.each { |key| grouped[pool_for_key(key)] << key }
      grouped.each { |pool, pool_keys| del_from_pool(pool, pool_keys) }
    end

    # Collects all keys matching *pattern* via `SCAN`.
    def scan_keys(pattern : String, count : Int32 = 200) : Array(String)
      pool = pool_for_key(pattern)
      keys = [] of String
      cursor = "0"
      loop do
        reply = pool.send_command(["SCAN", cursor, "MATCH", pattern, "COUNT", count.to_s]).as?(Array(Reply))
        break unless reply && reply.size == 2
        cursor = reply[0].as?(String) || "0"
        keys.concat(strings(reply[1]))
        break if cursor == "0"
      end
      keys.uniq
    end

    # Returns point-in-time utilization and wait metrics for all endpoint pools.
    def pool_stats : Array(PoolStats)
      @all_pools.map(&.stats)
    end

    # Returns point-in-time utilization and wait metrics for the pool handling *key*.
    def pool_stats(key : String) : PoolStats
      pool_for_key(key).stats
    end

    def close : Nil
      @all_pools.each(&.close)
    end

    private def mget_from_pool(pool : EndpointPool, keys : Array(String)) : Array(String?)
      results = Array(String?).new(keys.size)
      keys.each_slice(BATCH_SIZE) do |batch|
        args = Array(String).new(batch.size + 1)
        args << "MGET"
        args.concat(batch)
        reply = pool.send_command(args).as?(Array(Reply))
        unless reply && reply.size == batch.size
          raise Error.new("unexpected MGET reply")
        end
        reply.each { |item| results << item.as?(String) }
      end
      results
    end

    private def del_from_pool(pool : EndpointPool, keys : Array(String)) : Nil
      keys.each_slice(BATCH_SIZE) do |batch|
        args = Array(String).new(batch.size + 1)
        args << "DEL"
        args.concat(batch)
        pool.send_command(args)
      end
    end

    private def pool_for_key(key : String) : EndpointPool
      @prefix_pools.each do |(prefix, pool)|
        return pool if key.starts_with?(prefix)
      end
      @default_pool
    end

    private def pool_for_command(args : Array(String)) : EndpointPool
      return @default_pool if @prefix_pools.empty? || args.empty?

      cmd = args[0].upcase
      case cmd
      when "PING", "AUTH", "SELECT", "QUIT", "ECHO", "INFO", "DBSIZE"
        @default_pool
      when "SCAN"
        idx = 2
        while idx + 1 < args.size
          if args[idx].compare("MATCH", case_insensitive: true) == 0
            return pool_for_key(args[idx + 1])
          end
          idx += 2
        end
        @default_pool
      when "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO", "BLMPOP", "BZMPOP"
        pool_for_keys(cmd, counted_keys(args, 2))
      when "ZUNION", "ZINTER", "ZDIFF", "SINTERCARD", "ZINTERCARD", "LMPOP", "ZMPOP"
        pool_for_keys(cmd, counted_keys(args, 1))
      when "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE"
        pool_for_keys(cmd, args[1, 1] + counted_keys(args, 2))
      when "MGET", "DEL", "EXISTS", "UNLINK", "TOUCH", "WATCH", "PFCOUNT", "PFMERGE",
           "SINTER", "SUNION", "SDIFF", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE"
        pool_for_keys(cmd, args[1..])
      when "MSET", "MSETNX"
        pool_for_keys(cmd, args[1..].each_slice(2).map(&.first).to_a)
      when "RENAME", "RENAMENX", "COPY", "SMOVE", "RPOPLPUSH", "BRPOPLPUSH", "LMOVE", "BLMOVE",
           "ZRANGESTORE", "GEOSEARCHSTORE", "LCS"
        pool_for_keys(cmd, args[1, 2])
      when "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX"
        pool_for_keys(cmd, args[1...-1])
      when "BITOP"
        pool_for_keys(cmd, args.size > 2 ? args[2..] : [] of String)
      else
        args.size >= 2 ? pool_for_key(args[1]) : @default_pool
      end
    end

    # Keys of a command that carries its key count at *count_index*, directly before the keys.
    private def counted_keys(args : Array(String), count_index : Int32) : Array(String)
      count = args[count_index]?.try(&.to_i?) || 0
      first = count_index + 1
      return [] of String unless 0 < count <= args.size - first
      args[first, count]
    end

    private def pool_for_keys(cmd : String, keys : Array(String)) : EndpointPool
      return @default_pool if keys.empty?
      target = pool_for_key(keys[0])
      unless keys.all? { |key| pool_for_key(key) == target }
        raise Error.new("#{cmd} keys span multiple Druse endpoints")
      end
      target
    end
  end
end
