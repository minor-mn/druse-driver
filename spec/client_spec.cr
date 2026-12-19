require "./spec_helper"

# Minimal in-process RESP2 server for testing Client without external Redis/Druse.
private class MockRespServer
  getter commands = [] of Array(String)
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
end
