module DruseDriver
  record TcpEndpoint, host : String, port : Int32
  record UnixEndpoint, path : String
  alias Endpoint = TcpEndpoint | UnixEndpoint

  record ParsedUrl, endpoint : Endpoint, auth_args : Array(String)?, database : Int32?

  module Url
    def self.parse(url : String) : ParsedUrl
      uri = URI.parse(url)
      case uri.scheme
      when "redis"
        parse_tcp(uri)
      when "unix"
        parse_unix(uri)
      else
        raise Error.new("redis URL must use redis:// or unix://")
      end
    end

    private def self.parse_tcp(uri : URI) : ParsedUrl
      host = uri.hostname # without the brackets of an IPv6 literal
      raise Error.new("redis URL must include a host") unless host && !host.empty?

      auth_args = if password = uri.password
                    if (user = uri.user) && !user.empty?
                      ["AUTH", user, password]
                    else
                      ["AUTH", password]
                    end
                  end

      db_str = uri.path.to_s.lchop('/')
      database = unless db_str.empty?
        db_str.to_i? || raise Error.new("redis URL has an invalid database: #{db_str}")
      end
      if database && database < 0
        raise Error.new("redis URL has an invalid database: #{db_str}")
      end

      ParsedUrl.new(
        TcpEndpoint.new(host, uri.port || 6379),
        auth_args,
        database && database > 0 ? database : nil
      )
    end

    private def self.parse_unix(uri : URI) : ParsedUrl
      if (host = uri.host) && !host.empty?
        raise Error.new("unix URL must not include a host (use unix:///path/to.sock)")
      end
      path = URI.decode(uri.path.to_s)
      raise Error.new("unix URL must include a socket path") if path.empty? || path == "/"

      params = uri.query_params
      password = uri.password || params["password"]?
      user = if (u = uri.user) && !u.empty?
               u
             elsif (q = params["user"]?) && !q.empty?
               q
             end
      auth_args = if password
                    user ? ["AUTH", user, password] : ["AUTH", password]
                  end

      database = if (db_str = params["db"]?) && !db_str.empty?
                   db_str.to_i? || raise Error.new("unix URL has an invalid db parameter: #{db_str}")
                 end
      if database && database < 0
        raise Error.new("unix URL has an invalid db parameter: #{database}")
      end

      ParsedUrl.new(
        UnixEndpoint.new(path),
        auth_args,
        database && database > 0 ? database : nil
      )
    end
  end
end
