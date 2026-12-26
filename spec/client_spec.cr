require "./spec_helper"

# Minimal in-process RESP2 server for testing Client without external Redis/Druse.
private class MockRespServer
  getter commands = [] of Array(String)
  getter connections = 0
  getter open_connections = 0
  @server : TCPServer | UNIXServer
  @closed = false
  @handler : Array(String) -> String

  def initialize(@server : TCPServer | UNIXServer, &@handler : Array(String) -> String)
    spawn { accept_loop }
  end

  def self.tcp(&handler : Array(String) -> String) : {self, Int32}
    server = TCPServer.new("127.0.0.1", 0)
    port = server.local_address.port
    {new(server, &handler), port}
  end

  def self.unix(path : String, &handler : Array(String) -> String) : self
    File.delete?(path)
    new(UNIXServer.new(path), &handler)
  end

  def close : Nil
    @closed = true
    @server.close rescue nil
  end

  private def accept_loop : Nil
    until @closed
      socket = @server.accept? || break
      @connections += 1
      @open_connections += 1
      spawn { handle_client(socket) }
    end
  rescue IO::Error
  end

  private def handle_client(socket : Socket) : Nil
    loop do
      args = read_command(socket) || break
      @commands << args
      reply = @handler.call(args)
      break if reply == "__DROP__"
      socket << reply
      socket.flush
    end
  rescue IO::Error
  ensure
    socket.close rescue nil
    @open_connections -= 1
  end

  private def read_command(socket : Socket) : Array(String)?
    line = socket.gets || return nil
    return nil unless line.starts_with?('*')
    count = line[1..].chomp.to_i
    args = Array(String).new(count)
    count.times do
      len_line = socket.gets || return nil
      len = len_line[1..].chomp.to_i
      buf = Bytes.new(len)
      socket.read_fully(buf)
      crlf = uninitialized UInt8[2]
      socket.read_fully(crlf.to_slice)
      args << String.new(buf)
    end
    args
  end
end

private def bulk(value : String?) : String
  return "$-1\r\n" unless value
  "$#{value.bytesize}\r\n#{value}\r\n"
end

private def array(items : Array(String)) : String
  String.build do |io|
    io << '*' << items.size << "\r\n"
    items.each { |item| io << item }
  end
end

# Waits until the block is truthy, failing the example after one second.
private def wait_until(&) : Nil
  100.times do
    return if yield
    sleep 10.milliseconds
  end
  fail "condition was not met within 1 second"
end

describe DruseDriver::Client do
  it "sends AUTH and SELECT on connect and executes commands" do
    kv = {} of String => String
    server, port = MockRespServer.tcp do |args|
      case args[0]
      when "AUTH", "SELECT" then "+OK\r\n"
      when "PING"           then "+PONG\r\n"
      when "SET"
        kv[args[1]] = args[2]
        "+OK\r\n"
      when "GET"    then bulk(kv[args[1]]?)
      when "EXISTS" then ":#{kv.has_key?(args[1]) ? 1 : 0}\r\n"
      when "INCR"
        n = (kv[args[1]]?.try(&.to_i64) || 0_i64) + 1
        kv[args[1]] = n.to_s
        ":#{n}\r\n"
      when "EXPIRE", "EXPIREAT" then ":1\r\n"
      when "HSET"               then ":1\r\n"
      when "HGET"               then bulk("v1")
      when "HGETALL"            then array([bulk("f1"), bulk("v1"), bulk("f2"), bulk("v2")])
      when "HMGET"              then array([bulk("v1"), bulk(nil)])
      when "HINCRBY"            then ":5\r\n"
      when "SADD", "SREM"       then ":1\r\n"
      when "SMEMBERS"           then array([bulk("m1")])
      when "ZADD", "ZREM", "ZREMRANGEBYRANK"
        ":1\r\n"
      when "ZSCORE" then bulk("10")
      when "ZCARD"  then ":2\r\n"
      when "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE"
        if args.includes?("WITHSCORES")
          array([bulk("a"), bulk("10"), bulk("b"), bulk("20")])
        else
          array([bulk("a"), bulk("b")])
        end
      when "SCAN"
        array([bulk("0"), array([bulk("k1"), bulk("k2")])])
      else
        "+OK\r\n"
      end
    end

    client = DruseDriver::Client.new("redis://:secret@127.0.0.1:#{port}/2", pool_size: 2)
    client.ping_all!
    client.ping_all?.should be_true
    client.set("foo", "bar")
    client.get("foo").should eq("bar")
    client.exists?("foo").should be_true
    client.incr("cnt").should eq(1_i64)
    client.expire("foo", 60).should be_true
    client.expireat("foo", 1_900_000_000_i64).should be_true
    client.hset("h", {"f1" => "v1", "f2" => "v2"})
    client.hget("h", "f1").should eq("v1")
    client.hgetall("h").should eq({"f1" => "v1", "f2" => "v2"})
    client.hgetall_raw("h").size.should eq(4)
    client.hmget("h", ["f1", "missing"]).should eq({"f1" => "v1"})
    client.hmget("h", [] of String).should be_empty
    client.hincrby("h", "n", 5_i64).should eq(5_i64)
    client.sadd("s", "m1").should be_true
    client.smembers("s").should eq(["m1"])
    client.srem("s", "m1").should be_true
    client.zadd("z", 10_i64, "a")
    client.zscore("z", "a").should eq("10")
    client.zcard("z").should eq(2_i64)
    client.zrange("z").should eq(["a", "b"])
    client.zrange("z", 0, 1).should eq(["a", "b"])
    client.zrevrange("z", 2).should eq(["a", "b"])
    client.zrevrange_slice("z", 0, 1).should eq(["a", "b"])
    client.zrevrange_withscores("z").should eq([{"a", 10_i64}, {"b", 20_i64}])
    client.zrangebyscore("z", "-inf", "+inf").should eq(["a", "b"])
    client.zrevrangebyscore("z", "+inf", "-inf").should eq(["a", "b"])
    client.zremrangebyrank("z", 0, 0)
    client.scan_keys("k*").should eq(["k1", "k2"])

    server.commands[0].should eq(["AUTH", "secret"])
    server.commands[1].should eq(["SELECT", "2"])

    client.close
    client.close # idempotent
    expect_raises(DruseDriver::Error, /closed/) { client.get("foo") }
  ensure
    server.try(&.close)
  end

  it "routes commands by longest matching prefix and fans out mget/del across endpoints" do
    default_store = {"app:1" => "d1", "app:2" => "d2"}
    vuln_store = {"vuln:1" => "v1"}
    deep_store = {"vuln:cve:1" => "deep1"}

    default_srv, default_port = MockRespServer.tcp do |args|
      case args[0]
      when "PING" then "+PONG\r\n"
      when "GET"  then bulk(default_store[args[1]]?)
      when "MGET" then array(args[1..].map { |k| bulk(default_store[k]?) })
      when "DEL"
        args[1..].each { |k| default_store.delete(k) }
        ":#{args.size - 1}\r\n"
      else "+OK\r\n"
      end
    end

    vuln_srv, vuln_port = MockRespServer.tcp do |args|
      case args[0]
      when "PING" then "+PONG\r\n"
      when "GET"  then bulk(vuln_store[args[1]]?)
      when "MGET" then array(args[1..].map { |k| bulk(vuln_store[k]?) })
      when "DEL"
        args[1..].each { |k| vuln_store.delete(k) }
        ":#{args.size - 1}\r\n"
      else "+OK\r\n"
      end
    end

    deep_srv, deep_port = MockRespServer.tcp do |args|
      case args[0]
      when "PING" then "+PONG\r\n"
      when "GET"  then bulk(deep_store[args[1]]?)
      when "MGET" then array(args[1..].map { |k| bulk(deep_store[k]?) })
      when "DEL"
        args[1..].each { |k| deep_store.delete(k) }
        ":#{args.size - 1}\r\n"
      else "+OK\r\n"
      end
    end

    client = DruseDriver::Client.new(
      "redis://127.0.0.1:#{default_port}",
      pool_size: 2,
      prefix_urls: {
        "vuln:"     => "redis://127.0.0.1:#{vuln_port}",
        "vuln:cve:" => "redis://127.0.0.1:#{deep_port}",
      }
    )

    client.ping_all!
    client.get("app:1").should eq("d1")
    client.get("vuln:1").should eq("v1")
    client.get("vuln:cve:1").should eq("deep1")

    client.mget(["vuln:1", "app:2", "vuln:cve:1", "app:missing"]).should eq(["v1", "d2", "deep1", nil])

    client.del(["app:1", "vuln:1", "vuln:cve:1"])
    default_store.has_key?("app:1").should be_false
    vuln_store.has_key?("vuln:1").should be_false
    deep_store.has_key?("vuln:cve:1").should be_false

    expect_raises(DruseDriver::Error, /span multiple Druse endpoints/) do
      client.command("EVAL", "return 1", "2", "app:1", "vuln:1")
    end

    client.close
  ensure
    default_srv.try(&.close)
    vuln_srv.try(&.close)
    deep_srv.try(&.close)
  end

  it "retries once when a reused pooled connection is dropped for read-only commands" do
    calls = 0
    server, port = MockRespServer.tcp do |_args|
      calls += 1
      calls == 2 ? "__DROP__" : "+PONG\r\n"
    end

    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
    client.command("PING").should eq("PONG") # establishes pooled socket
    client.command("PING").should eq("PONG") # 2nd drops, retries as 3rd -> PONG
    calls.should eq(3)
    client.close
  ensure
    server.try(&.close)
  end

  it "does not automatically retry non-idempotent commands when a reused connection drops" do
    calls = 0
    server, port = MockRespServer.tcp do |args|
      calls += 1
      if args[0] == "PING"
        "+PONG\r\n"
      else
        "__DROP__"
      end
    end

    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
    client.command("PING").should eq("PONG") # establishes pooled socket
    expect_raises(IO::Error) { client.command("RPUSH", "queue:unregister", "user-1") }
    calls.should eq(2) # PING + 1 RPUSH (no retry)

    client.command("PING").should eq("PONG") # reconnects cleanly
    expect_raises(IO::Error) { client.command("EVAL", "return 1", "0") }
    calls.should eq(4) # + PING + 1 EVAL (no retry)
    client.close
  ensure
    server.try(&.close)
  end

  it "connects over a UNIX domain socket" do
    sock_path = File.join(Dir.tempdir, "druse_driver_spec_#{Random.rand(1_000_000)}.sock")
    server = MockRespServer.unix(sock_path) { |_args| "+PONG\r\n" }
    client = DruseDriver::Client.new("unix://#{sock_path}", pool_size: 1)
    client.ping_all!
    client.close
  ensure
    server.try(&.close)
    File.delete?(sock_path) if sock_path
  end

  it "retries non-idempotent commands on Broken pipe during write over a reused UNIX socket" do
    sock_path = File.join(Dir.tempdir, "druse_driver_epipe_#{Random.rand(1_000_000)}.sock")
    File.delete?(sock_path)

    server1 = UNIXServer.new(sock_path)
    server1_client : UNIXSocket? = nil
    server1_done = Channel(Nil).new(1)
    spawn do
      if sock = server1.accept?
        server1_client = sock
        # Reply to initial PING, then close the client socket to simulate server restart.
        line = sock.gets
        if line && line.starts_with?('*')
          count = line[1..].chomp.to_i
          count.times do
            len = sock.gets.not_nil![1..].chomp.to_i
            buf = Bytes.new(len)
            sock.read_fully(buf)
            crlf = uninitialized UInt8[2]
            sock.read_fully(crlf.to_slice)
          end
          sock << "+PONG\r\n"
          sock.flush
        end
        sock.close
      end
      server1_done.send(nil)
    end

    client = DruseDriver::Client.new("unix://#{sock_path}", pool_size: 1)
    client.command("PING").should eq("PONG") # establishes pooled socket
    server1_done.receive
    server1.close

    # Start replacement server on the same UNIX socket path.
    server2 = MockRespServer.unix(sock_path) { |_args| "+OK\r\n" }
    # Give the kernel a moment to surface EPIPE on the closed peer socket.
    sleep 10.milliseconds

    client.command("SET", "challenge:1", "payload").should eq("OK")
    server2.commands.should eq([["SET", "challenge:1", "payload"]])
    client.close
  ensure
    server1_client.try(&.close) rescue nil
    server1.try(&.close) rescue nil
    server2.try(&.close) rescue nil
    File.delete?(sock_path) if sock_path
  end

  it "invalidates stale sibling pooled sockets after a reused connection error" do
    sock_path = File.join(Dir.tempdir, "druse_driver_gen_#{Random.rand(1_000_000)}.sock")
    File.delete?(sock_path)

    server1_clients = [] of UNIXSocket
    server1_mutex = Mutex.new
    server1 = UNIXServer.new(sock_path)
    spawn do
      loop do
        sock = server1.accept? || break
        server1_mutex.synchronize { server1_clients << sock }
        spawn do
          loop do
            line = sock.gets || break
            break unless line.starts_with?('*')
            count = line[1..].chomp.to_i
            count.times do
              len = sock.gets.not_nil![1..].chomp.to_i
              buf = Bytes.new(len)
              sock.read_fully(buf)
              crlf = uninitialized UInt8[2]
              sock.read_fully(crlf.to_slice)
            end
            sock << "+PONG\r\n"
            sock.flush
          end
        rescue IO::Error
        end
      end
    rescue IO::Error
    end

    client = DruseDriver::Client.new("unix://#{sock_path}", pool_size: 4)
    # Warm up all 4 pooled slots on server1.
    ready = Channel(Nil).new(4)
    4.times do
      spawn do
        client.command("PING").should eq("PONG")
        ready.send(nil)
      end
    end
    4.times { ready.receive }

    # Wait briefly until all 4 sockets are registered, then simulate restart.
    sleep 10.milliseconds
    server1_mutex.synchronize do
      server1_clients.each { |sock| sock.close rescue nil }
    end
    server1.close

    server2 = MockRespServer.unix(sock_path) { |_args| "+OK\r\n" }
    sleep 10.milliseconds

    # All 4 subsequent non-idempotent commands should succeed cleanly.
    4.times do |i|
      client.command("SET", "challenge:#{i}", "v").should eq("OK")
    end
    server2.commands.size.should eq(4)
    client.close
  ensure
    server1.try(&.close) rescue nil
    server2.try(&.close) rescue nil
    File.delete?(sock_path) if sock_path
  end

  it "keeps the pooled connection after a server error reply" do
    server, port = MockRespServer.tcp do |args|
      args[0] == "GET" ? "-WRONGTYPE wrong kind\r\n" : "+PONG\r\n"
    end
    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
    3.times do
      expect_raises(DruseDriver::ServerError, /WRONGTYPE/) { client.get("k") }
    end
    client.command("PING").should eq("PONG")
    server.connections.should eq(1)
    client.close
  ensure
    server.try(&.close)
  end

  it "reconnects after error replies that precede a server-side close" do
    ["ERR max number of clients reached", "ERR Protocol error: bad"].each do |error|
      calls = 0
      server, port = MockRespServer.tcp { |_args| (calls += 1) == 1 ? "-#{error}\r\n" : "+OK\r\n" }
      client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
      expect_raises(DruseDriver::ServerError) { client.set("k", "v") }
      client.set("k", "v")
      server.connections.should eq(2)
      client.close
      server.close
    end
  end

  it "returns false from ping_all? when an endpoint is down or replies with an error" do
    unused = TCPServer.new("127.0.0.1", 0)
    down_port = unused.local_address.port
    unused.close
    DruseDriver::Client.new("redis://127.0.0.1:#{down_port}").ping_all?.should be_false

    server, port = MockRespServer.tcp { |_args| "-NOAUTH Authentication required.\r\n" }
    DruseDriver::Client.new("redis://127.0.0.1:#{port}").ping_all?.should be_false
  ensure
    server.try(&.close)
  end

  it "does not expose credentials in ping_all! errors" do
    server, port = MockRespServer.tcp { |args| args[0] == "AUTH" ? "+OK\r\n" : "+NOPE\r\n" }
    client = DruseDriver::Client.new("redis://:s3cret@127.0.0.1:#{port}")
    error = expect_raises(DruseDriver::Error) { client.ping_all! }
    error.message.should eq("redis PING failed for 127.0.0.1:#{port}")
  ensure
    server.try(&.close)
  end

  it "routes multi-key commands by their keys and rejects keys spanning endpoints" do
    default_srv, default_port = MockRespServer.tcp { |_args| "+default\r\n" }
    vuln_srv, vuln_port = MockRespServer.tcp { |_args| "+vuln\r\n" }
    client = DruseDriver::Client.new(
      "redis://127.0.0.1:#{default_port}",
      prefix_urls: {"vuln:" => "redis://127.0.0.1:#{vuln_port}"}
    )

    [
      %w[EVAL s 1 vuln:1 app:arg], %w[EVAL_RO s 1 vuln:1], %w[EVALSHA_RO s 1 vuln:1], %w[FCALL f 1 vuln:1],
      %w[MSET vuln:1 app:value vuln:2 y], %w[RENAME vuln:1 vuln:2], %w[SMOVE vuln:1 vuln:2 app:member],
      %w[SINTER vuln:1 vuln:2], %w[ZUNIONSTORE vuln:d 2 vuln:1 vuln:2 WEIGHTS 1 2],
      %w[SINTERCARD 2 vuln:1 vuln:2 LIMIT 1], %w[BLPOP vuln:1 vuln:2 0], %w[BITOP AND vuln:d vuln:1],
    ].each { |args| client.command(args).should eq("vuln") }

    [
      %w[EVAL_RO s 2 app:1 vuln:1], %w[MSET app:1 x vuln:1 y], %w[RENAME app:1 vuln:1],
      %w[SUNIONSTORE app:d vuln:1], %w[ZUNIONSTORE app:d 1 vuln:1], %w[ZDIFF 2 app:1 vuln:1],
      %w[BLPOP app:1 vuln:1 0], %w[BITOP AND app:d vuln:1],
    ].each do |args|
      expect_raises(DruseDriver::Error, /span multiple Druse endpoints/) { client.command(args) }
    end

    # Incomplete commands reach the server, which reports the arity error.
    %w[EVAL MSET RENAME BLPOP BITOP ZUNIONSTORE SINTERCARD].each do |cmd|
      client.command(cmd).should eq("default")
    end
    client.close
  ensure
    default_srv.try(&.close)
    vuln_srv.try(&.close)
  end

  it "converts sorted set scores to Int64 or Float64" do
    score = "1.9"
    server, port = MockRespServer.tcp { |_args| array([bulk("a"), bulk(score)]) }
    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}")
    client.zrevrange_withscores("z").should eq([{"a", 1_i64}])
    client.zrevrange_withscores_f64("z").should eq([{"a", 1.9}])

    score = "9007199254740993"
    client.zrevrange_withscores("z").should eq([{"a", 9007199254740993_i64}])

    score = "inf"
    expect_raises(DruseDriver::Error, /out of Int64 range: inf/) { client.zrevrange_withscores("z") }
    client.zrevrange_withscores_f64("z").should eq([{"a", Float64::INFINITY}])
    client.close
  ensure
    server.try(&.close)
  end

  it "raises on timeout without retrying and reconnects for the next command" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      gate.receive? if args[0] == "GET"
      "+PONG\r\n"
    end
    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1, timeout: 200.milliseconds)
    client.command("PING").should eq("PONG")
    expect_raises(IO::TimeoutError) { client.get("k") }
    server.commands.should eq([["PING"], ["GET", "k"]])

    client.command("PING").should eq("PONG")
    server.connections.should eq(2)
    client.close
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "makes callers wait for a free slot when the pool is exhausted" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      gate.receive? if args[1] == "first"
      bulk(args[1])
    end
    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
    results = Channel(String?).new(2)
    spawn { results.send(client.get("first")) }
    wait_until { server.commands.size == 1 }
    spawn { results.send(client.get("second")) }
    sleep 20.milliseconds
    server.commands.should eq([["GET", "first"]])

    gate.send(nil)
    results.receive.should eq("first")
    results.receive.should eq("second")
    server.connections.should eq(1)
    client.close
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "lets an in-flight command finish on close and rejects waiting callers" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      gate.receive?
      bulk(args[1])
    end
    client = DruseDriver::Client.new("redis://127.0.0.1:#{port}", pool_size: 1)
    in_flight = Channel(String?).new(1)
    waiting = Channel(Exception?).new(1)
    spawn { in_flight.send(client.get("first")) }
    wait_until { server.commands.size == 1 }
    spawn do
      client.get("second")
      waiting.send(nil)
    rescue ex
      waiting.send(ex)
    end
    sleep 20.milliseconds

    client.close
    error = waiting.receive
    error.should be_a(DruseDriver::Error)
    error.try(&.message).should eq("redis client is closed")

    gate.send(nil)
    in_flight.receive.should eq("first")
    wait_until { server.open_connections == 0 }
    server.commands.should eq([["GET", "first"]])
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "validates checkout_timeout, timeout, and max_waiters options" do
    expect_raises(ArgumentError, /timeout must be positive/) do
      DruseDriver::Client.new("redis://127.0.0.1:6379", timeout: 0.seconds)
    end
    expect_raises(ArgumentError, /checkout_timeout must be positive/) do
      DruseDriver::Client.new("redis://127.0.0.1:6379", checkout_timeout: 0.seconds)
    end
    expect_raises(ArgumentError, /max_waiters must be non-negative/) do
      DruseDriver::Client.new("redis://127.0.0.1:6379", max_waiters: -1)
    end

    client = DruseDriver::Client.new("redis://127.0.0.1:6379", pool_size: 3)
    client.checkout_timeout.should eq(DruseDriver::Client::DEFAULT_CHECKOUT_TIMEOUT)
    client.max_waiters.should eq(12)
    client.close
  end

  it "raises PoolExhaustedError when checkout_timeout elapses and recovers afterwards" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      case args[0]
      when "AUTH" then "+OK\r\n"
      when "GET"
        gate.receive? if args[1] == "slow"
        bulk(args[1])
      else
        "+PONG\r\n"
      end
    end

    events = [] of DruseDriver::CheckoutEvent
    client = DruseDriver::Client.new(
      "redis://:s3cret@127.0.0.1:#{port}",
      pool_size: 1,
      checkout_timeout: 60.milliseconds,
      on_checkout: ->(ev : DruseDriver::CheckoutEvent) { events << ev },
    )

    in_flight = Channel(String?).new(1)
    spawn { in_flight.send(client.get("slow")) }
    wait_until { server.commands.any? { |cmd| cmd == ["GET", "slow"] } }

    error = expect_raises(DruseDriver::PoolExhaustedError) { client.get("second") }
    error.reason.should eq(DruseDriver::PoolExhaustedError::Reason::Timeout)
    error.address.should eq("127.0.0.1:#{port}")
    error.message.to_s.should_not contain("s3cret")
    error.wait_time.should be >= 40.milliseconds
    error.in_use.should eq(1)
    error.waiters.should eq(0)

    # Health check uses the same pool and fails fast instead of hanging.
    client.ping_all?.should be_false

    gate.send(nil)
    in_flight.receive.should eq("slow")

    client.get("after").should eq("after")
    stats = client.pool_stats.first
    stats.in_use.should eq(0)
    stats.available.should eq(1)
    stats.waiters.should eq(0)
    stats.checkout_count.should eq(2_u64)
    stats.timeout_count.should eq(2_u64)
    stats.max_waiters_rejected_count.should eq(0_u64)
    stats.exhausted_count.should eq(2_u64)
    stats.max_wait_time.should be >= 40.milliseconds

    events.count(&.exhausted?).should eq(2)
    events.count { |ev| !ev.exhausted? }.should eq(2)
    client.close
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "rejects immediately with PoolExhaustedError when max_waiters is reached" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      gate.receive? if args[1] == "first"
      bulk(args[1])
    end

    events = [] of DruseDriver::CheckoutEvent
    client = DruseDriver::Client.new(
      "redis://127.0.0.1:#{port}",
      pool_size: 1,
      checkout_timeout: 5.seconds,
      max_waiters: 1,
      on_checkout: ->(ev : DruseDriver::CheckoutEvent) { events << ev },
    )

    first_done = Channel(String?).new(1)
    second_done = Channel(String?).new(1)
    spawn { first_done.send(client.get("first")) }
    wait_until { server.commands.size == 1 }

    spawn { second_done.send(client.get("second")) }
    wait_until { client.pool_stats.first.waiters == 1 }

    during = client.pool_stats.first
    during.in_use.should eq(1)
    during.available.should eq(0)
    during.waiters.should eq(1)

    started = Time.utc
    error = expect_raises(DruseDriver::PoolExhaustedError) { client.get("third") }
    elapsed = Time.utc - started
    elapsed.should be < 500.milliseconds
    error.reason.should eq(DruseDriver::PoolExhaustedError::Reason::MaxWaiters)
    error.wait_time.should eq(Time::Span::ZERO)
    error.in_use.should eq(1)
    error.waiters.should eq(1)

    gate.send(nil)
    first_done.receive.should eq("first")
    second_done.receive.should eq("second")

    stats = client.pool_stats.first
    stats.in_use.should eq(0)
    stats.waiters.should eq(0)
    stats.checkout_count.should eq(2_u64)
    stats.timeout_count.should eq(0_u64)
    stats.max_waiters_rejected_count.should eq(1_u64)
    stats.exhausted_count.should eq(1_u64)
    stats.total_wait_time.should be > Time::Span::ZERO
    stats.max_wait_time.should be > Time::Span::ZERO

    rejected = events.find { |ev| ev.exhausted_reason == DruseDriver::PoolExhaustedError::Reason::MaxWaiters }
    rejected.should_not be_nil
    client.close
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "supports max_waiters: 0 to reject any queuing immediately" do
    gate = Channel(Nil).new
    server, port = MockRespServer.tcp do |args|
      gate.receive? if args[1] == "first"
      bulk(args[1])
    end

    client = DruseDriver::Client.new(
      "redis://127.0.0.1:#{port}",
      pool_size: 1,
      checkout_timeout: 5.seconds,
      max_waiters: 0,
    )

    first_done = Channel(String?).new(1)
    spawn { first_done.send(client.get("first")) }
    wait_until { server.commands.size == 1 }

    error = expect_raises(DruseDriver::PoolExhaustedError) { client.get("second") }
    error.reason.should eq(DruseDriver::PoolExhaustedError::Reason::MaxWaiters)

    gate.send(nil)
    first_done.receive.should eq("first")
    client.close
  ensure
    gate.try(&.close)
    server.try(&.close)
  end

  it "exposes per-endpoint pool_stats and releases the slot if on_checkout raises" do
    default_srv, default_port = MockRespServer.tcp { |_args| "+OK\r\n" }
    vuln_srv, vuln_port = MockRespServer.tcp { |_args| "+OK\r\n" }

    should_raise = true
    client = DruseDriver::Client.new(
      "redis://127.0.0.1:#{default_port}",
      pool_size: 1,
      prefix_urls: {"vuln:" => "redis://127.0.0.1:#{vuln_port}"},
      on_checkout: ->(_ev : DruseDriver::CheckoutEvent) {
        if should_raise
          should_raise = false
          raise "callback boom"
        end
      },
    )

    expect_raises(Exception, "callback boom") { client.get("app:1") }
    # Slot must have been returned despite the callback exception.
    client.get("app:1").should eq("OK")
    client.get("vuln:1").should eq("OK")

    client.pool_stats.size.should eq(2)
    client.pool_stats("app:1").address.should eq("127.0.0.1:#{default_port}")
    client.pool_stats("app:1").in_use.should eq(0)
    client.pool_stats("app:1").checkout_count.should eq(2_u64)
    client.pool_stats("vuln:1").address.should eq("127.0.0.1:#{vuln_port}")
    client.pool_stats("vuln:1").checkout_count.should eq(1_u64)
    client.close
  ensure
    default_srv.try(&.close)
    vuln_srv.try(&.close)
  end
end
