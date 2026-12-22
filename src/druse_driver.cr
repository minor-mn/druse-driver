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

  alias Reply = String | Int64 | Nil | Array(Reply)
end

require "./druse_driver/url"
require "./druse_driver/protocol"
require "./druse_driver/endpoint_pool"
require "./druse_driver/commands"
require "./druse_driver/client"
