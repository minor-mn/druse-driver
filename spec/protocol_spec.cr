require "./spec_helper"

describe DruseDriver::Protocol do
  it "encodes commands in RESP2 including UTF-8 byte lengths" do
    io = IO::Memory.new
    DruseDriver::Protocol.write_command(io, ["SET", "key", "あ"])
    io.to_s.should eq("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\nあ\r\n")
  end

  it "decodes simple strings, integers, bulk strings, nulls, and nested arrays" do
    DruseDriver::Protocol.read_reply(IO::Memory.new("+PONG\r\n")).should eq("PONG")
    DruseDriver::Protocol.read_reply(IO::Memory.new(":42\r\n")).should eq(42_i64)
    DruseDriver::Protocol.read_reply(IO::Memory.new("$5\r\nhello\r\n")).should eq("hello")
    DruseDriver::Protocol.read_reply(IO::Memory.new("$-1\r\n")).should be_nil
    DruseDriver::Protocol.read_reply(IO::Memory.new("*-1\r\n")).should eq([] of DruseDriver::Reply)

    nested = "*2\r\n$1\r\n0\r\n*2\r\n$2\r\nk1\r\n$2\r\nk2\r\n"
    DruseDriver::Protocol.read_reply(IO::Memory.new(nested)).should eq(
      ["0", ["k1", "k2"] of DruseDriver::Reply] of DruseDriver::Reply
    )
  end

  it "consumes the whole array before raising a nested error reply" do
    io = IO::Memory.new("*3\r\n:1\r\n-ERR nested\r\n:2\r\n+NEXT\r\n")
    expect_raises(DruseDriver::ServerError, /ERR nested/) { DruseDriver::Protocol.read_reply(io) }
    DruseDriver::Protocol.read_reply(io).should eq("NEXT")
  end

  it "raises DruseDriver::Error on malformed integers and lengths" do
    [":abc\r\n", "$abc\r\n", "*abc\r\n", ":\r\n"].each do |reply|
      expect_raises(DruseDriver::Error, /invalid redis/) do
        DruseDriver::Protocol.read_reply(IO::Memory.new(reply))
      end
    end
  end

  it "raises on error replies, EOF, and unknown prefixes" do
    expect_raises(DruseDriver::Error, /ERR nope/) do
      DruseDriver::Protocol.read_reply(IO::Memory.new("-ERR nope\r\n"))
    end
    expect_raises(IO::EOFError) do
      DruseDriver::Protocol.read_reply(IO::Memory.new(""))
    end
    expect_raises(DruseDriver::Error, /invalid redis reply prefix/) do
      DruseDriver::Protocol.read_reply(IO::Memory.new("!weird\r\n"))
    end
  end
end
