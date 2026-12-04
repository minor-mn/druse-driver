module DruseDriver
  class Client
    include Commands

    DEFAULT_POOL_SIZE = 8
    DEFAULT_TIMEOUT   = 5.seconds
    BATCH_SIZE        = 200

    getter url : String
    getter pool_size : Int32
    getter timeout : Time::Span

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
    )
      raise ArgumentError.new("pool_size must be positive") unless @pool_size > 0
      @default_pool = EndpointPool.new(@url, @pool_size, @timeout)

      pools_by_url = {@url => @default_pool}
      routes = [] of {String, EndpointPool}
      prefix_urls.each do |prefix, target_url|
        raise ArgumentError.new("prefix must not be empty") if prefix.empty?
        pool = pools_by_url[target_url]? || begin
          created = EndpointPool.new(target_url, @pool_size, @timeout)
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
          raise Error.new("redis PING failed for #{pool.url}")
        end
      end
    end

    def ping_all? : Bool
      @all_pools.all? { |pool| pool.send_command(["PING"]) == "PONG" }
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
      when "EVAL", "EVALSHA"
        numkeys = args[2]?.try(&.to_i?) || 0
        if numkeys > 0 && args.size >= 3 + numkeys
          target = pool_for_key(args[3])
          (1...numkeys).each do |offset|
            if pool_for_key(args[3 + offset]) != target
              raise Error.new("#{cmd} keys span multiple Druse endpoints")
            end
          end
          target
        else
          @default_pool
        end
      when "MGET", "DEL", "EXISTS", "UNLINK"
        return @default_pool if args.size < 2
        target = pool_for_key(args[1])
        (2...args.size).each do |i|
          if pool_for_key(args[i]) != target
            raise Error.new("#{cmd} keys span multiple Druse endpoints")
          end
        end
        target
      else
        args.size >= 2 ? pool_for_key(args[1]) : @default_pool
      end
    end
  end
end
