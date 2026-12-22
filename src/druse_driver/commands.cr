module DruseDriver
  module Commands
    # --- String commands ---

    def get(key : String) : String?
      command("GET", key).as?(String)
    end

    def set(key : String, value : String) : Nil
      command("SET", key, value)
      nil
    end

    def setex(key : String, seconds : Int32 | Int64, value : String) : Nil
      command("SET", key, value, "EX", seconds.to_s)
      nil
    end

    def setexat(key : String, unix_seconds : Int64, value : String) : Nil
      command("SET", key, value, "EXAT", unix_seconds.to_s)
      nil
    end

    def setnx(key : String, value : String) : Bool
      command("SET", key, value, "NX") == "OK"
    end

    def incr(key : String) : Int64
      reply = command("INCR", key)
      reply.as?(Int64) || raise Error.new("unexpected INCR reply")
    end

    # --- Key commands ---

    def exists?(key : String) : Bool
      command("EXISTS", key) == 1_i64
    end

    def del(key : String) : Nil
      command("DEL", key)
      nil
    end

    def type(key : String) : String
      command("TYPE", key).as?(String) || "none"
    end

    def expire(key : String, seconds : Int32 | Int64) : Bool
      command("EXPIRE", key, seconds.to_s) == 1_i64
    end

    def expireat(key : String, unix_seconds : Int64) : Bool
      command("EXPIREAT", key, unix_seconds.to_s) == 1_i64
    end

    # --- Hash commands ---

    def hget(key : String, field : String) : String?
      command("HGET", key, field).as?(String)
    end

    def hset(key : String, field : String, value : String) : Nil
      command("HSET", key, field, value)
      nil
    end

    # Writes multiple fields in a single `HSET key f1 v1 f2 v2 ...` command.
    def hset(key : String, fields : Hash(String, String)) : Nil
      return if fields.empty?
      args = Array(String).new(2 + fields.size * 2)
      args << "HSET" << key
      fields.each { |field, value| args << field << value }
      command(args)
      nil
    end

    def hsetnx(key : String, field : String, value : String) : Bool
      command("HSETNX", key, field, value) == 1_i64
    end

    def hdel(key : String, field : String) : Nil
      command("HDEL", key, field)
      nil
    end

    def hvals(key : String) : Array(String)
      strings(command("HVALS", key))
    end

    def hgetall(key : String) : Hash(String, String)
      values = strings(command("HGETALL", key))
      values.each_slice(2).each_with_object({} of String => String) do |pair, hash|
        hash[pair[0]] = pair[1] if pair.size == 2
      end
    end

    def hgetall_raw(key : String) : Array(Reply)
      command("HGETALL", key).as?(Array(Reply)) || [] of Reply
    end

    def hmget(key : String, fields : Array(String)) : Hash(String, String)
      return {} of String => String if fields.empty?
      reply = command(["HMGET", key] + fields).as?(Array(Reply)) || raise Error.new("unexpected HMGET reply")
      fields.zip(reply).each_with_object({} of String => String) do |(field, value), hash|
        hash[field] = value if value.is_a?(String)
      end
    end

    def hincrby(key : String, field : String, delta : Int64) : Int64
      command("HINCRBY", key, field, delta.to_s).as?(Int64) || raise Error.new("unexpected HINCRBY reply")
    end

    # --- Set commands ---

    def sadd(key : String, member : String) : Bool
      command("SADD", key, member) == 1_i64
    end

    def srem(key : String, member : String) : Bool
      command("SREM", key, member) == 1_i64
    end

    def smembers(key : String) : Array(String)
      strings(command("SMEMBERS", key))
    end

    # --- Sorted Set commands ---

    def zadd(key : String, score : Int64, member : String) : Nil
      command("ZADD", key, score.to_s, member)
      nil
    end

    def zrem(key : String, member : String) : Nil
      command("ZREM", key, member)
      nil
    end

    def zscore(key : String, member : String) : String?
      command("ZSCORE", key, member).as?(String)
    end

    def zcard(key : String) : Int64
      command("ZCARD", key).as?(Int64) || 0_i64
    end

    def zrange(key : String, start_idx : Int32 | Int64 = 0_i64, stop_idx : Int32 | Int64 = -1_i64) : Array(String)
      strings(command("ZRANGE", key, start_idx.to_s, stop_idx.to_s))
    end

    def zrevrange(key : String, limit : Int32) : Array(String)
      return [] of String if limit <= 0
      strings(command("ZREVRANGE", key, "0", (limit - 1).to_s))
    end

    def zrevrange_slice(key : String, start_idx : Int32 | Int64, stop_idx : Int32 | Int64) : Array(String)
      strings(command("ZREVRANGE", key, start_idx.to_s, stop_idx.to_s))
    end

    # Scores are returned as integers: fractions are truncated, and a score outside
    # the `Int64` range (including `inf`) raises `Error`.
    # Use `#zrevrange_withscores_f64` for fractional or infinite scores.
    def zrevrange_withscores(key : String) : Array({String, Int64})
      zrevrange_score_pairs(key).compact_map do |(member, raw)|
        score = raw.to_i64? || raw.to_f64?.try { |value| score_to_i64(value, raw) } || next
        {member, score}
      end
    end

    def zrevrange_withscores_f64(key : String) : Array({String, Float64})
      zrevrange_score_pairs(key).compact_map do |(member, raw)|
        score = raw.to_f64? || next
        {member, score}
      end
    end

    def zrangebyscore(key : String, min : String, max : String) : Array(String)
      strings(command("ZRANGEBYSCORE", key, min, max))
    end

    def zrevrangebyscore(key : String, max : String, min : String) : Array(String)
      strings(command("ZREVRANGEBYSCORE", key, max, min))
    end

    def zremrangebyrank(key : String, start_idx : Int32 | Int64, stop_idx : Int32 | Int64) : Nil
      command("ZREMRANGEBYRANK", key, start_idx.to_s, stop_idx.to_s)
      nil
    end

    private def zrevrange_score_pairs(key : String) : Array({String, String})
      strings(command("ZREVRANGE", key, "0", "-1", "WITHSCORES")).each_slice(2).compact_map do |pair|
        {pair[0], pair[1]} if pair.size == 2
      end.to_a
    end

    private def score_to_i64(value : Float64, raw : String) : Int64
      value.to_i64
    rescue OverflowError
      raise Error.new("score out of Int64 range: #{raw}")
    end

    private def strings(reply : Reply) : Array(String)
      reply.as?(Array(Reply)).try(&.compact_map(&.as?(String))) || [] of String
    end
  end
end
