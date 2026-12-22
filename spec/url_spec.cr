require "./spec_helper"

describe DruseDriver::Url do
  it "matches VERSION to shard.yml" do
    shard_version = YAML.parse(File.read(File.join(__DIR__, "..", "shard.yml")))["version"].as_s
    DruseDriver::VERSION.should eq(shard_version)
  end

  it "parses redis:// URLs with host, port, auth, and db" do
    parsed = DruseDriver::Client.parse_url("redis://127.0.0.1:6379/0")
    parsed.endpoint.should eq(DruseDriver::TcpEndpoint.new("127.0.0.1", 6379))
    parsed.auth_args.should be_nil
    parsed.database.should be_nil

    with_auth = DruseDriver::Client.parse_url("redis://:secret@db.local:6380/2")
    with_auth.endpoint.should eq(DruseDriver::TcpEndpoint.new("db.local", 6380))
    with_auth.auth_args.should eq(["AUTH", "secret"])
    with_auth.database.should eq(2)

    with_acl = DruseDriver::Client.parse_url("redis://alice:secret@db.local")
    with_acl.endpoint.should eq(DruseDriver::TcpEndpoint.new("db.local", 6379))
    with_acl.auth_args.should eq(["AUTH", "alice", "secret"])
  end

  it "strips the brackets from IPv6 hosts" do
    parsed = DruseDriver::Client.parse_url("redis://[::1]:6380")
    parsed.endpoint.should eq(DruseDriver::TcpEndpoint.new("::1", 6380))
  end

  it "decodes percent-encoded credentials" do
    DruseDriver::Client.parse_url("redis://:a%2Bb%40c@db.local").auth_args.should eq(["AUTH", "a+b@c"])
    DruseDriver::Client.parse_url("unix:///tmp/a.sock?password=a%2Bb").auth_args.should eq(["AUTH", "a+b"])
  end

  it "parses unix:// URLs with path, query auth, and db" do
    parsed = DruseDriver::Client.parse_url("unix:///tmp/druse.sock")
    parsed.endpoint.should eq(DruseDriver::UnixEndpoint.new("/tmp/druse.sock"))
    parsed.auth_args.should be_nil
    parsed.database.should be_nil

    with_params = DruseDriver::Client.parse_url("unix:///tmp/druse.sock?user=bob&password=pw&db=3")
    with_params.endpoint.should eq(DruseDriver::UnixEndpoint.new("/tmp/druse.sock"))
    with_params.auth_args.should eq(["AUTH", "bob", "pw"])
    with_params.database.should eq(3)
  end

  it "rejects invalid URLs" do
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("http://127.0.0.1:6379") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("redis:///0") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("redis://127.0.0.1/abc") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("redis://127.0.0.1/-1") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("unix://host/tmp/a.sock") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("unix:///") }
    expect_raises(DruseDriver::Error) { DruseDriver::Client.parse_url("unix:///tmp/a.sock?db=bad") }
  end
end
